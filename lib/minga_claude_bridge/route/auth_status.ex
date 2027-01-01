defmodule MingaClaudeBridge.Route.AuthStatus do
  @moduledoc """
  Runs `claude auth status --json` under the bridge launch environment and classifies local sign-in and explicit entitlement signals without exposing account data, credentials, or raw payloads.

  `claude auth status --json` reports local authentication state, not full server-side subscription entitlement. Only definitive signals are treated as unusable:

    * `loggedIn: false` (or `authMethod: "none"` when not logged in) -> `:signed_out`.
    * Explicit no-subscription / revoked / inactive entitlement fields -> `{:no_subscription, :explicit}`.
    * `loggedIn: true` with a non-empty `subscriptionType` -> `{:signed_in, plan_label}` (plan label only, never email, org id, or login metadata).
    * `loggedIn: true` without `subscriptionType` and without an explicit denial -> `:inconclusive`.
    * Malformed JSON, unrecognized shapes, non-zero exit status, or timeouts -> `{:error, reason}`, which callers must treat as transient/inconclusive rather than revocation.

  If the public response identifies a signed-in account, the result also carries an opaque fingerprint. It is safe to compare in memory and contains none of the original fields.
  """

  alias MingaClaudeBridge.{Binary, Env, OsProcess, OsUser}

  @max_bytes 64 * 1024

  @no_entitlement_statuses ~w(none inactive canceled cancelled expired no_subscription revoked)

  @no_subscription_pattern ~r/no active (?:claude(?: code)? )?subscription|subscription (?:has been |is )?(?:cancel(?:l)?ed|expired|inactive|required)|requires? an? active (?:claude(?: code)? )?subscription|does not have (?:an? active )?(?:claude(?: code)? )?subscription|without an? active (?:claude(?: code)? )?subscription|not entitled to (?:use )?claude(?: code)?\b/i

  @typedoc "A public login observation may carry an opaque account fingerprint, never email, org id, token, or raw payload."
  @type result :: classification() | {:identified, binary(), classification()}
  @type classification ::
          :signed_out
          | {:no_subscription, :explicit}
          | {:signed_in, String.t()}
          | :inconclusive
          | {:error,
             :claude_not_found
             | {:invalid_cli_override, atom()}
             | {:forbidden_env, [String.t()]}
             | {:invalid_env, [String.t()]}
             | :timeout
             | {:exit_status, integer()}
             | :invalid_json
             | :unrecognized
             | :output_too_large}

  @doc """
  Runs `claude auth status --json` using the given transport options and route credential environment map. Returns a safe classified result. Never logs raw output or environment values.
  """
  @spec run(keyword(), Env.env_map(), pos_integer()) :: result()
  def run(transport_opts, credential_env, timeout)
      when is_list(transport_opts) and is_map(credential_env) and is_integer(timeout) and
             timeout > 0 do
    parent_env = Keyword.get_lazy(transport_opts, :parent_env, &System.get_env/0)
    os_user = Keyword.get_lazy(transport_opts, :os_user, &OsUser.name/0)

    with {:ok, path} <- executable(transport_opts, parent_env),
         {:ok, env} <- Env.child_env(parent_env, credential_env, os_user: os_user) do
      exec_status(path, env, timeout)
    end
  end

  @doc "Classifies raw JSON stdout from `claude auth status --json`."
  @spec classify_json(binary()) :: result()
  def classify_json(output) when is_binary(output) do
    case JSON.decode(output) do
      {:ok, map} when is_map(map) -> classify_map(map)
      {:ok, _other} -> {:error, :unrecognized}
      {:error, _reason} -> {:error, :invalid_json}
    end
  end

  @doc "Classifies a decoded `claude auth status --json` object without retaining account fields."
  @spec classify_map(map()) :: result()
  def classify_map(%{"loggedIn" => false}), do: :signed_out

  def classify_map(%{"loggedIn" => true} = map) do
    classification =
      cond do
        no_entitlement_account?(map) -> {:no_subscription, :explicit}
        plan = plan_label(map) -> {:signed_in, plan}
        true -> :inconclusive
      end

    case account_identity(map) do
      nil ->
        classification

      identity ->
        {:identified, :crypto.hash(:sha256, :erlang.term_to_binary(identity)), classification}
    end
  end

  def classify_map(%{"authMethod" => "none"} = map) do
    if Map.get(map, "loggedIn") == true, do: :inconclusive, else: :signed_out
  end

  def classify_map(_other), do: {:error, :unrecognized}

  defp account_identity(%{"authMethod" => "none"}), do: nil

  defp account_identity(map) do
    with nil <- public_field(map, ["accountUuid", "accountId"]) do
      case {public_field(map, ["email"]), public_field(map, ["orgId", "organizationId"])} do
        {email, org} when is_binary(email) and is_binary(org) ->
          {:email_and_org, String.downcase(email), org}

        _unidentified ->
          nil
      end
    else
      account -> {:account, account}
    end
  end

  defp public_field(map, fields) do
    Enum.find_value(fields, fn field ->
      case Map.get(map, field) do
        value when is_binary(value) ->
          case String.trim(value) do
            "" -> nil
            value -> value
          end

        _missing ->
          nil
      end
    end)
  end

  @doc "Returns true only when a map contains an explicit no-subscription or revoked-entitlement signal. Missing plan labels return false."
  @spec no_entitlement_account?(map() | nil) :: boolean()
  def no_entitlement_account?(map) when is_map(map) do
    explicit_false_entitlement?(map) or explicit_inactive_status?(map)
  end

  def no_entitlement_account?(_other), do: false

  @doc "Returns true only when structured `:billing_error` text explicitly states the account lacks an active Claude subscription. Generic billing, payment, credit, quota, and rate-limit errors return false."
  @spec no_subscription_text?(String.t() | nil) :: boolean()
  def no_subscription_text?(text) when is_binary(text),
    do: Regex.match?(@no_subscription_pattern, text)

  def no_subscription_text?(_other), do: false

  @doc ~S(Formats a non-empty `subscriptionType` as a display plan label such as "Claude Pro" or "Claude Max", or `nil` when missing. Never reads email, org, or credential fields.)
  @spec plan_label(map() | nil) :: String.t() | nil
  def plan_label(%{"subscriptionType" => type}) when is_binary(type) do
    case String.trim(type) do
      "" ->
        nil

      trimmed ->
        if String.starts_with?(String.downcase(trimmed), "claude "),
          do: trimmed,
          else: "Claude " <> String.capitalize(trimmed)
    end
  end

  def plan_label(_other), do: nil

  defp explicit_false_entitlement?(map) do
    Map.get(map, "hasSubscription") == false or
      Map.get(map, "has_subscription") == false or
      Map.get(map, "entitled") == false
  end

  defp explicit_inactive_status?(map) do
    Enum.any?(
      ["subscriptionStatus", "entitlementStatus", "subscription_status", "entitlement_status"],
      fn key ->
        case Map.get(map, key) do
          value when is_binary(value) ->
            String.downcase(String.trim(value)) in @no_entitlement_statuses

          _other ->
            false
        end
      end
    )
  end

  defp executable(opts, parent_env) do
    case Keyword.get(opts, :executable) do
      nil ->
        Binary.resolve([env: parent_env] ++ Keyword.get(opts, :binary, []))

      path ->
        if Path.type(path) == :absolute,
          do: {:ok, path},
          else: {:error, {:invalid_cli_override, :not_absolute}}
    end
  end

  defp exec_status(path, env, timeout) do
    port =
      Port.open({:spawn_executable, path}, [
        :binary,
        :exit_status,
        :hide,
        args: ["auth", "status", "--json"],
        env: env
      ])

    deadline = System.monotonic_time(:millisecond) + timeout
    collect(port, [], 0, deadline)
  rescue
    _error -> {:error, :unrecognized}
  end

  defp collect(port, acc, size, deadline) do
    remaining = max(deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {^port, {:data, data}} ->
        next_size = size + byte_size(data)

        if next_size > @max_bytes do
          close_and_kill(port)
          {:error, :output_too_large}
        else
          collect(port, [acc, data], next_size, deadline)
        end

      {^port, {:exit_status, 0}} ->
        acc |> IO.iodata_to_binary() |> classify_json()

      {^port, {:exit_status, status}} ->
        {:error, {:exit_status, status}}
    after
      remaining ->
        close_and_kill(port)
        {:error, :timeout}
    end
  end

  defp close_and_kill(port) do
    os_pid = Port.info(port, :os_pid)
    Port.close(port)
    drain_port(port)

    case os_pid do
      {:os_pid, pid} when is_integer(pid) -> OsProcess.signal(pid, :kill)
      _none -> :ok
    end
  rescue
    ArgumentError -> drain_port(port)
  end

  defp drain_port(port) do
    receive do
      {^port, _message} -> drain_port(port)
    after
      0 -> :ok
    end
  end
end
