defmodule MingaClaudeBridge.Route do
  @moduledoc """
  The `MingaAgent.InferenceRoute` that serves Claude models through the user's Claude Code login.

  Minga runs the agent: tools, approvals, retries, and history. This route only turns each Minga request into input for a long-lived Claude Code process (`MingaClaudeBridge.Session`) and turns the session's events back into Minga route events.

  ## Conversations

  Each Minga conversation (`ConversationRef.session_id`) has at most one live session, started under `MingaClaudeBridge.SessionSupervisor` and found through `MingaClaudeBridge.Registry`. Its working directory key is derived from the conversation id, so it is stable across restarts. The session stops when the Minga agent session that owns the conversation (`ConversationRef.owner`) exits.

  For a `:turn` request the route compares the request with what the session has seen (`MingaClaudeBridge.History`, built by `MingaClaudeBridge.Route.Mapping`):

    * The request adds only tool results, and the session waits for them: the results answer the held tool calls.
    * The request adds only user messages, and the session is idle: they are sent as the next prompt.
    * An edit, branch, reset, compaction, changed launch configuration, dead session, or mix of tool results and user input starts a fresh process under the same credential. Earlier text and images are imported, and tool calls and results are marked as history rather than recreated as live calls.
    * A new credential cannot receive a conversation bound to a different credential. Exact tool results can still settle calls already in flight on the original process.

  After a turn finishes without an error, the session records the request's history plus the reply in the same normalized form Minga sends next time. A turn that ends with Claude Code's `result` also refreshes plan usage with `get_usage` on the now idle session.

  `:summary` and `:title` requests, and turns without a conversation id, run in an isolated session with no tools and no session persistence. It stops when the stream ends, is cancelled, or its consumer exits.

  ## Streams

  `stream/1` sends the request to the session with the calling process as the subscriber and returns a lazy stream that drains the session's `{ref, event}` messages in that process. The session monitors the subscriber, so a consumer that exits aborts the turn. `cancel`, which Minga calls when the user stops a turn or the consumer exits early, stops the conversation's Claude Code process; the next request starts a fresh one.

  If Claude Code times out while responding, the route stops that session and ends the stream with `{:finish, {:error, :timeout}}`. Minga decides whether to retry or offer Continue. The next request starts fresh with the history Minga supplies, including any tool results it has already recorded.
  """

  @behaviour MingaAgent.InferenceRoute

  alias MingaAgent.InferenceRoute.{Credential, Request, Response}
  alias MingaClaudeBridge.{Env, History, Launch, Session, Status}
  alias MingaClaudeBridge.Route.{Config, Mapping, Probe}
  alias MingaClaudeBridge.Session.Request, as: SessionRequest

  require Logger

  @install_remedy "Claude Code is not installed. Install it from https://claude.com/claude-code, then run `claude auth login`."
  @sign_in_remedy "Claude Code is not signed in. Run `claude auth login` in a terminal, then try again."
  @no_subscription_remedy "Your Claude account does not have an active Claude Code subscription. Manage your subscription, then re-check."
  @hidden_reasons [:not_signed_in, :no_subscription]

  # Callbacks

  @impl true
  def models(config), do: config |> Config.load() |> models_from_config()

  defp models_from_config(%Config{} = config) do
    # Never start Claude Code here: Minga lists models during registration.
    # Availability probes record the real list (or `:hidden` after a confirmed unusable check).
    case Status.models(config.status) do
      [_ | _] = entries ->
        entries |> to_models(Status.context_windows(config.status)) |> with_fallback()

      :hidden ->
        []

      _unprobed_or_empty ->
        Mapping.fallback_models()
    end
  end

  @doc """
  Checks readiness and returns the route's visible catalog in one step for Minga's `InferenceRoute.discover/2` callback.

  Runs a fresh probe (bypassing the short TTL cache) unless this credential has an active plan limit. Discovery readiness is shared across credentials, so a plan limit keeps the shared route ready and its models visible; the usage report shows the limit, and requests with the limited credential are refused until recovery. Returns `[]` only for confirmed signed-out or no-subscription results, and `:keep_models` for transient failures and plan limits.
  """
  @impl true
  @spec discover(keyword() | Config.t(), Credential.t() | nil) ::
          {MingaAgent.InferenceRoute.availability(),
           [MingaAgent.InferenceRoute.Model.t()] | :keep_models}
  def discover(config, credential) when is_list(config),
    do: discover(Config.load(config), credential)

  def discover(%Config{} = config, credential) do
    {env, base_key} = bind_credential(config, credential)

    {key, auth} =
      case base_key do
        {:local_login, _launch_key} -> observe_auth(config, env, base_key)
        _oauth -> {base_key, nil}
      end

    case Status.active_limit(config.status, key) do
      {:rate_limited, _resets_at} ->
        limited_discovery(config, Status.ready_label(config.status))

      nil ->
        {_key, auth} = if auth, do: {key, auth}, else: observe_auth(config, env, key)
        discover_unlimited(config, env, key, auth)
    end
  end

  defp discover_unlimited(config, env, key, auth) do
    case probe_availability(config, env, key, auth) do
      {:ready, label, models} ->
        case Status.confirm_discovery(config.status, key, label, models) do
          :ok ->
            Status.use_plan_windows(config.status, key)
            start_measurement(config, env, key)
            {{:ready, label}, models_from_config(config)}

          {:limited, shared_label} ->
            limited_discovery(config, shared_label)
        end

      {:unavailable, reason, _remedy} = availability ->
        Status.put(config.status, key, availability)
        {availability, if(reason in @hidden_reasons, do: [], else: :keep_models)}
    end
  end

  defp limited_discovery(config, fallback_label) do
    label =
      case installed_status(config, MingaClaudeBridge.route_id()) do
        %{availability: {:ready, label}} -> label
        _unknown_or_older_host -> fallback_label
      end

    {{:ready, label}, :keep_models}
  end

  defp installed_status(%Config{host_status: read}, id) when is_function(read, 1), do: read.(id)

  defp installed_status(%Config{}, id) do
    registry = MingaAgent.InferenceRouteRegistry

    if Code.ensure_loaded?(registry) and function_exported?(registry, :cached_statuses, 1) do
      read = Function.capture(registry, :cached_statuses, 1)
      Map.get(read.(registry), id)
    end
  end

  @impl true
  def availability(route_id, credential), do: availability(route_id, credential, Config.load())

  @impl true
  def stream(%Request{} = request), do: stream(request, Config.load())

  @impl true
  def classify_error({:session_dead, reason}), do: classify_error(reason)
  def classify_error({:transport_start_failed, reason}), do: classify_error(reason)

  def classify_error(:claude_not_found), do: {:unreachable, @install_remedy}

  def classify_error({:invalid_cli_override, _why}),
    do:
      {:unreachable,
       "CLAUDE_BRIDGE_CLI must be the absolute path of an executable `claude`. Fix or unset it."}

  def classify_error(:not_signed_in), do: {:auth_failed, @sign_in_remedy}

  def classify_error(:no_subscription), do: {:auth_failed, @no_subscription_remedy}

  def classify_error({:claude_auth_error, _error}),
    do:
      {:auth_failed, "Claude Code could not authenticate. Check your sign-in and account access."}

  def classify_error(:billing_error),
    do: {:provider_error, "Claude Code reported a billing error. Check your Claude plan."}

  def classify_error({:rate_limited, resets_at}),
    do: {:usage_limit_reached, Status.limit_remedy(resets_at)}

  def classify_error({:claude_rate_limit, text}) do
    if plan_limit_text?(text),
      do: classify_error({:rate_limited, nil}),
      else: {:rate_limited, "Claude Code is temporarily rate limited. Try again shortly."}
  end

  def classify_error({:claude_error, _subtype, text}) when is_binary(text) do
    cond do
      plan_limit_text?(text) -> classify_error({:rate_limited, nil})
      text =~ ~r/rate limit/i -> classify_error({:claude_rate_limit, text})
      true -> {:provider_error, "Claude Code reported an error: #{text}"}
    end
  end

  def classify_error(:credential_changed),
    do:
      {:auth_failed,
       "This conversation uses a different Claude credential. Start a new conversation to use the current credential."}

  def classify_error(:credential_binding_unavailable),
    do:
      {:unreachable,
       "The Claude bridge could not verify this conversation's credential. Try again."}

  def classify_error({:claude_exited, status}),
    do:
      {:provider_error,
       "Claude Code stopped unexpectedly (#{inspect(status)}). Send the message again to retry with a new Claude Code process."}

  def classify_error({:unsupported_version, version}),
    do:
      {:provider_error,
       "Claude Code #{version || "(unknown version)"} is older than #{Launch.min_version()}, the oldest version the bridge supports. Run `claude update`."}

  def classify_error({:unexpected_tools, names}),
    do:
      {:provider_error,
       "Stopped for safety: Claude Code offered tools other than Minga's (#{Enum.join(names, ", ")}), so the bridge stopped it before the model could use them. Check for company-managed Claude Code settings."}

  def classify_error(:missing_system_init),
    do:
      {:provider_error,
       "Stopped for safety: Claude Code produced output before reporting its tools. Update Claude Code with `claude update` and try again."}

  def classify_error({:forbidden_env, keys}),
    do:
      {:auth_failed,
       "routes.claude_bridge.env in credentials.json cannot set #{Enum.join(keys, ", ")}. Remove them."}

  def classify_error({:invalid_env, keys}),
    do:
      {:auth_failed,
       "routes.claude_bridge.env in credentials.json has invalid variables: #{Enum.join(keys, ", ")}."}

  def classify_error(:startup_timeout),
    do:
      {:unreachable,
       "Claude Code did not start in time. Run `claude` in a terminal to check that it works."}

  def classify_error(:timeout),
    do: {:timeout, "Claude Code did not respond in time."}

  def classify_error({:initialize_failed, message}),
    do: {:provider_error, "Claude Code refused to start a bridge session: #{message}"}

  def classify_error({:protocol_error, _reason}),
    do:
      {:provider_error,
       "Claude Code sent output the bridge cannot read. Update Claude Code and the bridge, then try again."}

  def classify_error({:transport_error, _reason}),
    do:
      {:provider_error, "The connection to Claude Code failed. Send the message again to retry."}

  def classify_error(:interrupt_timeout),
    do:
      {:provider_error,
       "Claude Code did not stop when asked, so the bridge stopped it. Send the message again to retry."}

  def classify_error(reason) when reason in [:aborted, :session_stopped],
    do: {:provider_error, "The Claude Code turn was stopped."}

  def classify_error({:invalid_tool_results, _detail}),
    do:
      {:internal_error,
       "The bridge could not match tool results to Claude Code's tool calls. Start a new message."}

  def classify_error({:invalid_phase, _tag}),
    do: {:internal_error, "Claude Code is still busy with the previous request. Try again."}

  def classify_error(_reason),
    do:
      {:unknown,
       "The Claude bridge failed. Open *Messages* for details, or set CLAUDE_BRIDGE_DEBUG=1 and try again."}

  # Entry points with an explicit config

  @doc "`availability/2` with an explicit config."
  @spec availability(String.t(), Credential.t() | nil, Config.t()) ::
          MingaAgent.InferenceRoute.availability()
  def availability(_route_id, credential, %Config{} = config) do
    {env, base_key} = bind_credential(config, credential)
    key = known_credential(config, base_key)

    case Status.active_limit(config.status, key) do
      {:rate_limited, resets_at} -> {:unavailable, :rate_limited, Status.limit_remedy(resets_at)}
      nil -> cached_availability(config, env, base_key, key)
    end
  end

  defp cached_availability(config, env, base_key, key) do
    case Status.cached(config.status, key, config.availability_ttl) do
      {:ok, availability} -> availability
      :miss -> fresh_availability(config, env, base_key)
    end
  end

  defp fresh_availability(config, env, base_key) do
    {key, auth} = observe_auth(config, env, base_key)

    case Status.active_limit(config.status, key) do
      {:rate_limited, resets_at} ->
        {:unavailable, :rate_limited, Status.limit_remedy(resets_at)}

      nil ->
        probe_route_availability(config, env, key, auth)
    end
  end

  defp probe_route_availability(config, env, key, auth) do
    case probe_availability(config, env, key, auth) do
      {:ready, label, models} ->
        availability = {:ready, label}
        Status.put(config.status, key, availability)

        case Status.active_limit(config.status, key) do
          {:rate_limited, resets_at} ->
            {:unavailable, :rate_limited, Status.limit_remedy(resets_at)}

          nil ->
            Status.put_models(config.status, models)
            start_measurement(config, env, key)
            availability
        end

      {:unavailable, _reason, _remedy} = availability ->
        Status.put(config.status, key, availability)
        availability
    end
  end

  # Plan usage and context windows are measured beside the availability check, never on it:
  # a background task with its own probe session, at most one per credential, under the bridge's
  # task supervisor. Windows already measured within the window TTL are not measured again.
  defp start_measurement(config, env, key) do
    Status.start_measurement(config.status, key, fn -> measure(config, env, key) end)
  end

  defp measure(config, env, key) do
    deadline = System.monotonic_time(:millisecond) + config.measure_deadline

    case Probe.start_ready(config, env, key, "measure-") do
      {:ok, session, info} ->
        model_ids = for %{"value" => id} <- info.models, is_binary(id), do: id
        # Usage first and reported at once: it changes between checks, the windows rarely do.
        case Probe.usage(session, deadline) do
          {:ok, usage} ->
            Status.put_usage(config.status, key, usage)

          {:error, reason} ->
            Logger.warning("claude_bridge: usage check failed (#{usage_failure(reason)})")

            Status.usage_failed(config.status)
        end

        stale = Status.stale_models(config.status, key, model_ids, config.window_ttl)
        windows = Probe.context_windows(session, stale, deadline)
        Probe.stop(session)
        Status.put_context_windows(config.status, key, windows)

      {:error, _reason} ->
        :ok
    end
  end

  @doc "`stream/1` with an explicit config."
  @spec stream(Request.t(), Config.t()) :: {:ok, Response.t()}
  def stream(%Request{conversation: conversation} = request, %Config{} = config) do
    {env, base_key} = bind_credential(config, request.credential)
    key = stream_credential(config, env, base_key)
    credential = {env, key}
    id = conversation_id(conversation)

    case admit_conversation(config, id, key) do
      :ok ->
        stream_admitted(request, id, config, credential)

      {:error, :credential_changed} ->
        case {conversation, List.last(request.messages)} do
          {%{purpose: :turn}, %{role: :tool}} ->
            turn(request, id, config, credential, :held_tools_only)

          _other ->
            {:ok, failed(:credential_changed)}
        end

      {:error, reason} ->
        {:ok, failed(reason)}
    end
  end

  defp stream_admitted(
         %Request{conversation: %{purpose: :turn}} = request,
         id,
         config,
         credential
       )
       when is_binary(id),
       do: turn(request, id, config, credential, :new_input_allowed)

  defp stream_admitted(request, _id, config, {_env, key} = credential) do
    case Status.active_limit(config.status, key) do
      nil -> isolated(request, config, credential)
      limit -> reject_limited(config, key, limit)
    end
  end

  defp conversation_id(%{session_id: id}) when is_binary(id) and id != "", do: id
  defp conversation_id(_no_id), do: nil

  defp admit_conversation(_config, nil, _key), do: :ok
  defp admit_conversation(config, id, key), do: Status.bind_conversation(config.status, id, key)

  # Availability

  defp probe_availability(config, env, key, auth_status) do
    case auth_status do
      :signed_out ->
        {:unavailable, :not_signed_in, @sign_in_remedy}

      {:no_subscription, :explicit} ->
        {:unavailable, :no_subscription, @no_subscription_remedy}

      {:error, :claude_not_found} = error ->
        unavailable(elem(error, 1))

      {:error, {kind, _detail} = reason}
      when kind in [:invalid_cli_override, :forbidden_env, :invalid_env] ->
        unavailable(reason)

      {:signed_in, auth_label} ->
        probe_initialize(config, env, key, auth_label)

      _inconclusive_or_skip_or_transient ->
        probe_initialize(config, env, key, nil)
    end
  end

  defp probe_initialize(config, env, key, auth_label) do
    case Probe.run(config, env, key) do
      {:ok, %{account: account} = info} ->
        cond do
          Probe.explicitly_signed_out?(account) ->
            {:unavailable, :not_signed_in, @sign_in_remedy}

          Probe.no_entitlement?(account) ->
            {:unavailable, :no_subscription, @no_subscription_remedy}

          true ->
            {:ready, ready_label(account || %{}, auth_label, config, key), info.models}
        end

      {:error, reason} ->
        unavailable(reason)
    end
  end

  defp ready_label(account, auth_label, config, key) do
    case Probe.plan_label(account, auth_label || Status.usage_label(config.status, key)) do
      "Claude Code" -> Probe.inconclusive_label()
      label -> label
    end
  end

  defp unavailable(:claude_not_found), do: {:unavailable, :claude_not_found, @install_remedy}

  defp unavailable({:invalid_cli_override, _} = reason),
    do: {:unavailable, :claude_not_found, elem(classify_error(reason), 1)}

  defp unavailable({:unsupported_version, _} = reason),
    do: {:unavailable, :unsupported_version, elem(classify_error(reason), 1)}

  defp unavailable({kind, _keys} = reason) when kind in [:forbidden_env, :invalid_env],
    do: {:unavailable, :invalid_route_credential, elem(classify_error(reason), 1)}

  defp unavailable(reason) when reason in [:timeout, :startup_timeout],
    do: {:unavailable, :unreachable, elem(classify_error(:startup_timeout), 1)}

  defp unavailable(reason),
    do:
      {:unavailable, :claude_failed,
       "Claude Code failed to start (#{failure_tag(reason)}). Run `claude` in a terminal to see why."}

  # Log only safe failure tags, never raw Claude Code messages or probe payloads.
  defp usage_failure({:control_error, _message}), do: "control_error"
  defp usage_failure(reason), do: failure_tag(reason)

  defp failure_tag({tag, _detail}) when is_atom(tag), do: Atom.to_string(tag)
  defp failure_tag(tag) when is_atom(tag), do: Atom.to_string(tag)
  defp failure_tag(_other), do: "error"

  # Turns

  defp turn(request, conversation_id, config, {_env, key} = credential, admission) do
    effort = Mapping.effort(request)
    tools = Mapping.tools(request.tools)

    history_request = %{
      purpose: :turn,
      entries: Mapping.entries(request.messages),
      fingerprint: Mapping.fingerprint(request, effort)
    }

    # Claude Code keeps every prompt it received, even in a failed or stopped turn.
    # So anything but a success makes the next request start fresh.
    record = fn
      session, session_key, {:completed, text, calls, reason} ->
        entries = history_request.entries ++ [Mapping.assistant_entry(text, calls)]

        history =
          History.record(History.new(), %{
            entries: entries,
            fingerprint: history_request.fingerprint
          })

        remember(session, history)

        # A turn that reached Claude Code's `result` leaves the session idle for `get_usage`.
        if reason in [:stop, :length, :refusal], do: refresh_usage(config, session, session_key)

      session, _session_key, :failed ->
        remember(session, History.new())
    end

    plan = plan(config, conversation_id, key, request, history_request, tools)

    case plan do
      # Answer tool calls already in flight with the credential that actually ran the query.
      {:continue, session, session_key,
       %SessionRequest{kind: {:tool_results, _}} = session_request} ->
        send_request(config, session, session_request, session_key, record, fn -> :ok end)

      _other when admission == :held_tools_only ->
        {:ok, failed(:credential_changed)}

      _other ->
        dispatch_new_input(config, key, plan, record, fn ->
          start_fresh(config, conversation_id, request, effort, tools, credential, record)
        end)
    end
  end

  defp dispatch_new_input(config, key, plan, record, start_fresh) do
    case {Status.active_limit(config.status, key), plan} do
      {{:rate_limited, _resets_at} = limit, _plan} ->
        reject_limited(config, key, limit)

      {nil, {:continue, session, ^key, session_request}} ->
        send_request(config, session, session_request, key, record, fn -> :ok end)

      {nil, :fresh} ->
        start_fresh.()
    end
  end

  defp plan(config, conversation_id, key, request, history_request, tools) do
    with {session, session_key} <- lookup(config, conversation_id),
         {:continue, new} <- History.compare(Session.seen(session), history_request),
         {:ok, session_request} <-
           continue_request(
             Mapping.continuation(Enum.take(request.messages, -length(new))),
             Session.phase(session),
             tools,
             key == session_key
           ) do
      {:continue, session, session_key, session_request}
    else
      _fresh -> :fresh
    end
  catch
    :exit, _session_gone -> :fresh
  end

  defp continue_request({:tool_results, results}, :awaiting_tool_results, tools, _same_launch?),
    do: {:ok, SessionRequest.tool_results(results, tools)}

  defp continue_request({:prompt, blocks}, :idle, tools, true),
    do: {:ok, SessionRequest.prompt(blocks, tools)}

  defp continue_request(_continuation, _phase, _tools, _same_launch?), do: :fresh

  defp start_fresh(config, conversation_id, request, effort, tools, credential, record) do
    stop_conversation(config, conversation_id)
    {_env, key} = credential
    registration = {:conversation, conversation_id, make_ref()}

    opts =
      session_opts(config, request, effort, tools, credential,
        session_key: Mapping.workdir_key(conversation_id)
      ) ++
        [
          name: {:via, Registry, {config.registry, registration, key}},
          owner: conversation_owner(request)
        ]

    case DynamicSupervisor.start_child(config.supervisor, {Session, opts}) do
      {:ok, session} ->
        prompt = SessionRequest.prompt(Mapping.fresh_prompt(request.messages), tools)
        send_request(config, session, prompt, key, record, fn -> :ok end)

      {:error, reason} ->
        {:ok, failed(reason)}
    end
  end

  defp isolated(request, config, {_env, key} = credential) do
    effort = Mapping.effort(request)

    opts =
      session_opts(config, request, effort, [], credential,
        session_key: "isolated-" <> MingaClaudeBridge.Workdir.random_key()
      ) ++
        [owner: self()]

    case Session.start(opts) do
      {:ok, session} ->
        prompt = SessionRequest.prompt(Mapping.fresh_prompt(request.messages), [])
        send_request(config, session, prompt, key, nil, fn -> stop_session(session) end)

      {:error, reason} ->
        {:ok, failed(reason)}
    end
  end

  defp session_opts(config, request, effort, tools, {env, key}, transport_extra) do
    {transport, transport_opts} = config.transport

    transport_opts =
      transport_opts
      |> Keyword.merge(transport_extra)
      |> Keyword.put(:credential_env, env)

    [
      transport: {transport, transport_opts},
      system_prompt: request.system,
      model: Mapping.cli_model(request),
      effort: effort,
      tools: tools,
      min_version: Launch.min_version(),
      persist_session: false,
      on_rate_limit: GenServer.whereis(config.status),
      credential_key: key
    ] ++ config.session_opts
  end

  defp send_request(config, session, session_request, key, record, cleanup) do
    case Session.request(session, session_request, self()) do
      {:ok, ref} ->
        {:ok, response(config, session, ref, key, record, cleanup)}

      {:error, reason} ->
        if record, do: record.(session, key, :failed)
        cleanup.()
        {:ok, failed(reason)}
    end
  catch
    :exit, _session_gone ->
      cleanup.()
      {:ok, failed({:claude_exited, :session_down})}
  end

  defp response(config, session, ref, key, record, cleanup) do
    events =
      Stream.resource(
        fn -> %{monitor: Process.monitor(session), text: [], calls: [], done: false} end,
        &next_event(&1, config, session, ref, key, record),
        fn acc ->
          Process.demonitor(acc.monitor, [:flush])
          cleanup.()
        end
      )

    # A stopped turn leaves no Claude Code process behind. The next request
    # starts fresh anyway, because Claude Code's transcript holds the stopped prompt.
    cancel = fn ->
      if record, do: record.(session, key, :failed)
      stop_session(session)
      cleanup.()
      :ok
    end

    %Response{events: events, cancel: cancel}
  end

  defp next_event(%{done: true} = acc, _config, _session, _ref, _key, _record), do: {:halt, acc}

  defp next_event(acc, config, session, ref, key, record) do
    monitor = acc.monitor

    receive do
      {^ref, {:finish, {:error, :timeout}} = event} ->
        stop_session(session)
        {[event], %{acc | done: true}}

      {^ref, {:finish, reason}} ->
        reason = finish_reason(reason, config, key)

        if record, do: record.(session, key, outcome(reason, acc))

        {[{:finish, reason}], %{acc | done: true}}

      {^ref, {:text, text} = event} ->
        {[event], %{acc | text: [acc.text, text]}}

      {^ref, {:tool_call, call} = event} ->
        {[Mapping.event(event)], %{acc | calls: [call | acc.calls]}}

      {^ref, event} ->
        {[Mapping.event(event)], acc}

      {:DOWN, ^monitor, :process, _pid, _reason} ->
        {[{:finish, {:error, {:claude_exited, :session_down}}}], %{acc | done: true}}
    end
  end

  defp outcome({:error, _reason}, _acc), do: :failed

  defp outcome(reason, acc),
    do: {:completed, IO.iodata_to_binary(acc.text), Enum.reverse(acc.calls), reason}

  defp finish_reason({:error, :no_subscription} = error, config, key) do
    Status.no_subscription(config.status, key, @no_subscription_remedy)
    error
  end

  defp finish_reason({:error, {:claude_error, _subtype, text}} = error, _config, _key)
       when is_binary(text),
       do: if(plan_limit_text?(text), do: {:error, {:rate_limited, nil}}, else: error)

  defp finish_reason(reason, _config, _key), do: reason

  defp plan_limit_text?(text), do: text =~ ~r/(usage|plan|weekly|session) limit|hit your limit/i

  defp reject_limited(config, key, reason) do
    Status.use_plan_windows(config.status, key)
    {:ok, failed(reason)}
  end

  defp failed(reason), do: %Response{events: [{:finish, {:error, reason}}], cancel: fn -> :ok end}

  # Sessions

  defp lookup(config, conversation_id) do
    config.registry
    |> Registry.select([
      {{{:conversation, conversation_id, :_}, :"$1", :"$2"}, [], [{{:"$1", :"$2"}}]}
    ])
    |> Enum.find(fn {session, _key} -> Process.alive?(session) end)
  end

  defp stop_conversation(config, conversation_id) do
    config.registry
    |> Registry.select([{{{:conversation, conversation_id, :_}, :"$1", :_}, [], [:"$1"]}])
    |> Enum.each(&DynamicSupervisor.terminate_child(config.supervisor, &1))
  end

  defp remember(session, history) do
    Session.remember(session, history)
  catch
    :exit, _session_gone -> :ok
  end

  defp stop_session(session) do
    GenServer.stop(session, :normal, 5_000)
  catch
    :exit, _already_stopped -> :ok
  end

  # The Minga agent session that owns the conversation. The Claude Code process stops when it exits.
  defp conversation_owner(%Request{conversation: %{owner: owner}}) when is_pid(owner), do: owner
  defp conversation_owner(_request), do: nil

  defp bind_credential(%Config{transport: {_transport, opts}}, credential),
    do: Env.bind_credential(credential_env(credential), opts)

  defp observe_auth(config, env, key) do
    {identity, classification} =
      case Probe.auth_status(config, env) do
        {:identified, identity, classification} -> {identity, classification}
        classification -> {nil, classification}
      end

    case key do
      {:local_login, _launch_key} ->
        {Status.observe_local_login(config.status, key, identity), classification}

      _oauth ->
        {key, classification}
    end
  end

  defp known_credential(config, {:local_login, _launch_key} = key) do
    case Status.local_credential(config.status, key) do
      :unprobed -> key
      known -> known
    end
  end

  defp known_credential(_config, key), do: key

  defp stream_credential(config, env, {:local_login, _launch_key} = key) do
    case Status.local_credential(config.status, key) do
      :unprobed -> elem(observe_auth(config, env, key), 0)
      known -> known
    end
  end

  defp stream_credential(_config, _env, key), do: key

  defp credential_env(%Credential{env: env}) when is_map(env), do: env
  defp credential_env(%{env: env}) when is_map(env), do: env
  defp credential_env(_none), do: %{}

  # The refresh runs beside the stream, under the bridge's task supervisor: a failure or a busy
  # session keeps the known windows, and reports no usage only when none are known.
  defp refresh_usage(config, session, key) do
    Task.Supervisor.start_child(config.tasks, fn ->
      case Session.control(session, %{"subtype" => "get_usage", "skip_behaviors" => true}, 5_000) do
        {:ok, usage} ->
          Status.put_usage(config.status, key, usage)

        {:error, reason} ->
          Logger.debug("claude_bridge: usage refresh failed (#{usage_failure(reason)})")

          Status.usage_failed(config.status)
      end
    end)
  catch
    # The task supervisor is gone when the extension is stopping; skip this refresh.
    :exit, _reason -> :ok
  end

  defp to_models(entries, windows) do
    entries
    |> Enum.flat_map(fn entry ->
      case Mapping.model(entry, windows) do
        {:ok, model} -> [model]
        :error -> []
      end
    end)
    |> Enum.uniq_by(& &1.id)
  end

  defp with_fallback([]), do: Mapping.fallback_models()
  defp with_fallback(models), do: models
end
