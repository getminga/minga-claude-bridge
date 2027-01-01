defmodule MingaClaudeBridge.Status do
  @moduledoc """
  Holds the route's last known readiness and plan limits, and reports changes to Minga.

    * Availability results are cached per credential for a short time, so opening `/model` repeatedly does not start Claude Code every time.
    * Sessions send credential-scoped `rate_limit_event`s here. A rejection with a future reset blocks new requests for that credential until it resets or the same subprocess reports recovery for the same quota window. Minga's shared route readiness cannot represent an individual credential's quota.
    * Plan windows (`MingaAgent.InferenceRoute.PlanWindow`) come from `get_usage` answers (`put_usage/3`) and rate-limit events, merged by `MingaClaudeBridge.Route.PlanUsage` for the same credential. Minga displays the last reported set of windows.
    * The route lists models using the last probe's model list and measured context windows. Windows are cached per credential and model with their measurement time.
    * Background measurements run under a `Task.Supervisor`, at most one per credential at a time (`start_measurement/3`).

  Reports go through the reporter `MingaClaudeBridge` received when it registered the route. The reporter and both report functions are options so tests can observe reports.
  """

  use GenServer

  alias MingaClaudeBridge.Env
  alias MingaClaudeBridge.Route.{PlanUsage, Probe}
  alias MingaClaudeBridge.Wire.RateLimit

  @hidden_reasons [:not_signed_in, :no_subscription]
  @inconclusive_label Probe.inconclusive_label()

  @reporter_key {MingaClaudeBridge, :reporter}

  @type availability ::
          {:ready, String.t()} | {:unavailable, atom(), String.t()}

  @type report_fun :: (term(), availability() -> term())

  @doc "Stores the reporter from route registration for every later status server."
  @spec put_reporter(term()) :: :ok
  def put_reporter(reporter), do: :persistent_term.put(@reporter_key, reporter)

  @doc """
  Starts the status server.

  Options: `:name`, `:reporter` (defaults to the stored reporter), `:report` (a two-argument function, defaults to `Minga.Extension.ModelRoutes.report_status/2`), `:report_usage` (a two-argument function, defaults to `Minga.Extension.ModelRoutes.report_usage/2`), `:tasks` (the `Task.Supervisor` for measurements; without it no measurement starts), and `:notify` (a pid that receives `{:claude_bridge_measurement, :started | :finished, key}`, for tests).
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {name_opts, opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, opts, name_opts)
  end

  @doc "Returns a cached availability for `key` when it is younger than `ttl` milliseconds."
  @spec cached(GenServer.server(), term(), non_neg_integer()) :: {:ok, availability()} | :miss
  def cached(server, key, ttl), do: call(server, {:cached, key, ttl}, :miss)

  @doc "Caches an availability result for `key`."
  @spec put(GenServer.server(), term(), availability()) :: :ok
  def put(server, key, availability), do: call(server, {:put, key, availability}, :ok)

  @doc "Confirms a ready catalog for discovery, unless quota was reported during that probe."
  @spec confirm_discovery(GenServer.server(), Env.credential_key(), String.t(), [map()]) ::
          :ok | {:limited, String.t()}
  def confirm_discovery(server, key, label, models),
    do: call(server, {:confirm_discovery, key, label, models}, :ok)

  @doc "Records a confirmed no-subscription denial for credential `key`: caches it, clears hidden models when no other credential is ready, and reports it to Minga."
  @spec no_subscription(GenServer.server(), term(), String.t()) :: :ok
  def no_subscription(server, key, remedy) when is_binary(remedy),
    do: call(server, {:no_subscription, key, remedy}, :ok)

  @doc "Returns the model entries of Claude Code's last `initialize` answer, `:hidden` after a confirmed signed-out or no-subscription result (when no other credential is usable), or `nil` before the first probe or when the server is not running."
  @spec models(GenServer.server()) :: [map()] | :hidden | nil
  def models(server), do: call(server, :models, nil)

  @doc "Records the model entries of a probe."
  @spec put_models(GenServer.server(), [map()]) :: :ok
  def put_models(server, models) when is_list(models),
    do: call(server, {:put_models, models}, :ok)

  @doc "Returns the most recently measured context window in tokens per model id, across credentials. Empty before the first measurement."
  @spec context_windows(GenServer.server()) :: %{String.t() => pos_integer()}
  def context_windows(server), do: call(server, :context_windows, %{})

  @doc "Records the context windows measured for credential `key`. Models it could not measure keep their earlier value."
  @spec put_context_windows(GenServer.server(), term(), %{String.t() => pos_integer()}) :: :ok
  def put_context_windows(server, key, windows) when is_map(windows),
    do: call(server, {:put_context_windows, key, windows}, :ok)

  @doc "Returns the ids among `model_ids` whose window for credential `key` is missing or older than `ttl` milliseconds."
  @spec stale_models(GenServer.server(), term(), [String.t()], non_neg_integer()) :: [String.t()]
  def stale_models(server, key, model_ids, ttl),
    do: call(server, {:stale_models, key, model_ids, ttl}, model_ids)

  @doc """
  Starts `fun` as the background measurement for credential `key` under the task supervisor. Returns `:busy` while a measurement for `key` runs and `:unavailable` without a task supervisor.
  """
  @spec start_measurement(GenServer.server(), term(), (-> term())) :: :ok | :busy | :unavailable
  def start_measurement(server, key, fun) when is_function(fun, 0),
    do: call(server, {:start_measurement, key, fun}, :unavailable)

  @doc "Returns the plan label of the last `get_usage` answer for credential `key`, for example \"Claude Max\", or `nil`."
  @spec usage_label(GenServer.server(), term()) :: String.t() | nil
  def usage_label(server, key), do: call(server, {:usage_label, key}, nil)

  @doc """
  Records a `get_usage` answer read with credential `key`: refreshes every plan window and reports them. An answer without windows reports an empty list, so Minga clears stale windows.

  The plan name can inform the next discovery for this credential. Background usage never changes the host's selected account.
  """
  @spec put_usage(GenServer.server(), term(), map()) :: :ok
  def put_usage(server, key, answer) when is_map(answer),
    do: call(server, {:put_usage, key, answer}, :ok)

  @doc """
  Records that a `get_usage` check failed. Known plan windows stay as they are, because the failure is usually transient. When no window is known, an empty list is reported, so Minga shows that usage is unknown instead of waiting for a report.
  """
  @spec usage_failed(GenServer.server()) :: :ok
  def usage_failed(server), do: call(server, :usage_failed, :ok)

  @doc "Returns the last reported plan windows in display order."
  @spec plan_windows(GenServer.server()) :: [MingaAgent.InferenceRoute.PlanWindow.t()]
  def plan_windows(server), do: call(server, :plan_windows, [])

  @doc "Shows this credential's plan windows if Minga is displaying another credential's."
  @spec use_plan_windows(GenServer.server(), term()) :: :ok
  def use_plan_windows(server, key), do: call(server, {:use_plan_windows, key}, :ok)

  @doc "Returns the last confirmed shared ready label, or the generic route label before any confirmation."
  @spec ready_label(GenServer.server()) :: String.t()
  def ready_label(server), do: call(server, :ready_label, "Claude Code")

  @doc "Binds an identified conversation to its first credential for the lifetime of the bridge."
  @spec bind_conversation(GenServer.server(), String.t(), Env.credential_key()) ::
          :ok | {:error, :credential_changed | :credential_binding_unavailable}
  def bind_conversation(server, id, key) do
    call(
      server,
      {:bind_conversation, id, Env.quota_key(key)},
      {:error, :credential_binding_unavailable}
    )
  end

  @doc "Returns the known active plan limit for this credential, or `nil`."
  @spec active_limit(GenServer.server(), term()) :: {:rate_limited, number()} | nil
  def active_limit(server, key), do: call(server, {:active_limit, Env.quota_key(key)}, nil)

  @doc "Returns the latest observed local login for these launch settings, or `:unprobed`."
  @spec local_credential(GenServer.server(), Env.credential_key()) ::
          Env.credential_key() | :unprobed
  def local_credential(server, {:local_login, launch_key}),
    do: call(server, {:local_credential, launch_key}, :unprobed)

  @doc "Updates the local identity only on a positive account observation."
  @spec observe_local_login(GenServer.server(), Env.credential_key(), binary() | nil) ::
          Env.credential_key()
  def observe_local_login(server, {:local_login, launch_key} = key, identity),
    do: call(server, {:observe_local_login, launch_key, identity}, key)

  @doc "Records a credential's rate-limit event with its observation order."
  @spec rate_limit(GenServer.server(), Env.credential_key(), pos_integer(), RateLimit.t()) :: :ok
  def rate_limit(server, key, sequence, %RateLimit{} = rate_limit) do
    GenServer.cast(server, {:rate_limit, self(), key, sequence, rate_limit})
  end

  @doc "Returns the remedy text for a reached plan limit."
  @spec limit_remedy(number() | nil) :: String.t()
  def limit_remedy(nil),
    do: "Your Claude plan limit is reached. Wait for it to reset, then try again."

  def limit_remedy(resets_at) when is_number(resets_at) do
    at = resets_at |> trunc() |> DateTime.from_unix!() |> Calendar.strftime("%Y-%m-%d %H:%M UTC")
    "Your Claude plan limit is reached. It resets at #{at}."
  end

  defp call(server, message, fallback) do
    GenServer.call(server, message)
  catch
    :exit, _reason -> fallback
  end

  @impl true
  def init(opts) do
    {:ok,
     %{
       reporter:
         Keyword.get_lazy(opts, :reporter, fn -> :persistent_term.get(@reporter_key, nil) end),
       report: Keyword.get(opts, :report, &default_report/2),
       cache: %{},
       cutoffs: %{},
       observed_windows: %{},
       local_logins: %{},
       conversations: %{},
       shared_ready: nil,
       models: nil,
       context_windows: %{},
       windows: %{},
       reported_windows_key: nil,
       credential_states: %{},
       ready_labels: %{},
       usage_labels: %{},
       measuring: %{},
       tasks: Keyword.get(opts, :tasks),
       notify: Keyword.get(opts, :notify),
       report_usage: Keyword.get(opts, :report_usage, &default_report_usage/2)
     }}
  end

  @impl true
  def handle_call({:cached, key, ttl}, _from, state) do
    now = System.monotonic_time(:millisecond)

    reply =
      case Map.get(state.cache, key) do
        {availability, at} when now - at <= ttl -> {:ok, availability}
        _missing_or_old -> :miss
      end

    {:reply, reply, state}
  end

  def handle_call({:put, key, availability}, _from, state) do
    {:reply, :ok, put_availability(state, key, availability)}
  end

  def handle_call({:confirm_discovery, key, label, models}, _from, state) do
    case current_limit(state, Env.quota_key(key)) do
      {nil, state} ->
        state = put_availability(state, key, {:ready, label})
        {:reply, :ok, %{state | shared_ready: {key, label}, models: models}}

      {{:rate_limited, _resets_at}, state} ->
        {:reply, {:limited, shared_ready_label(state)}, state}
    end
  end

  def handle_call({:no_subscription, key, remedy}, _from, state) do
    availability = {:unavailable, :no_subscription, remedy}
    other_usable? = other_credential_usable?(state.credential_states, key)
    state = put_availability(state, key, availability)
    unless other_usable?, do: report(state, availability)
    {:reply, :ok, state}
  end

  def handle_call({:active_limit, key}, _from, state) do
    {limit, state} = current_limit(state, key)
    {:reply, limit, state}
  end

  def handle_call(:ready_label, _from, state), do: {:reply, shared_ready_label(state), state}

  def handle_call({:local_credential, launch_key}, _from, state) do
    credential =
      case Map.fetch(state.local_logins, launch_key) do
        {:ok, quota_key} -> {quota_key, launch_key}
        :error -> :unprobed
      end

    {:reply, credential, state}
  end

  def handle_call({:observe_local_login, launch_key, identity}, _from, state) do
    previous = Map.get(state.local_logins, launch_key, :local_login)
    quota_key = if identity, do: {:local_login, identity}, else: previous
    state = %{state | local_logins: Map.put(state.local_logins, launch_key, quota_key)}

    state =
      if previous == :local_login and quota_key != :local_login,
        do: attribute_local_cutoffs(state, quota_key),
        else: state

    {:reply, {quota_key, launch_key}, state}
  end

  def handle_call({:bind_conversation, id, quota_key}, _from, state) do
    case Map.fetch(state.conversations, id) do
      {:ok, ^quota_key} ->
        {:reply, :ok, state}

      {:ok, _other} ->
        {:reply, {:error, :credential_changed}, state}

      :error ->
        {:reply, :ok, %{state | conversations: Map.put(state.conversations, id, quota_key)}}
    end
  end

  def handle_call(:models, _from, state), do: {:reply, state.models, state}

  def handle_call({:put_models, models}, _from, state),
    do: {:reply, :ok, %{state | models: models}}

  def handle_call(:context_windows, _from, state) do
    latest =
      state.context_windows
      |> Enum.sort_by(fn {_key_and_model, {_tokens, at}} -> at end)
      |> Map.new(fn {{_key, model}, {tokens, _at}} -> {model, tokens} end)

    {:reply, latest, state}
  end

  def handle_call({:put_context_windows, key, windows}, _from, state) do
    now = System.monotonic_time(:millisecond)
    measured = Map.new(windows, fn {model, tokens} -> {{key, model}, {tokens, now}} end)
    {:reply, :ok, %{state | context_windows: Map.merge(state.context_windows, measured)}}
  end

  def handle_call({:stale_models, key, model_ids, ttl}, _from, state) do
    now = System.monotonic_time(:millisecond)

    stale =
      Enum.reject(model_ids, fn model ->
        case Map.get(state.context_windows, {key, model}) do
          {_tokens, at} -> now - at < ttl
          nil -> false
        end
      end)

    {:reply, stale, state}
  end

  def handle_call({:start_measurement, _key, _fun}, _from, %{tasks: nil} = state),
    do: {:reply, :unavailable, state}

  def handle_call({:start_measurement, key, fun}, _from, state) do
    if Map.has_key?(state.measuring, key) do
      {:reply, :busy, state}
    else
      {:ok, pid} = Task.Supervisor.start_child(state.tasks, fun)
      monitor = Process.monitor(pid)
      notify(state, {:claude_bridge_measurement, :started, key})
      {:reply, :ok, %{state | measuring: Map.put(state.measuring, key, monitor)}}
    end
  end

  def handle_call({:usage_label, key}, _from, state),
    do: {:reply, Map.get(state.usage_labels, key), state}

  def handle_call({:put_usage, key, answer}, _from, state) do
    quota_key = Env.quota_key(key)

    state = %{
      state
      | windows: Map.put(state.windows, quota_key, PlanUsage.from_get_usage(answer))
    }

    state = publish_windows(state, quota_key)
    {:reply, :ok, adopt_usage_label(state, key, PlanUsage.plan_label(answer))}
  end

  def handle_call(:usage_failed, _from, state) do
    if reported_windows(state) == %{}, do: report_windows(state, [])
    {:reply, :ok, state}
  end

  def handle_call(:plan_windows, _from, state),
    do: {:reply, display_windows(state), state}

  def handle_call({:use_plan_windows, key}, _from, state) do
    quota_key = Env.quota_key(key)

    state =
      if state.reported_windows_key not in [nil, quota_key],
        do: publish_windows(state, quota_key),
        else: state

    {:reply, :ok, state}
  end

  @impl true
  def handle_cast({:rate_limit, session, key, sequence, rate_limit}, state),
    do: {:noreply, observe_limit(state, session, key, sequence, rate_limit)}

  @impl true
  def handle_info(
        {:claude_bridge_rate_limit, session, key, sequence, %RateLimit{} = rate_limit},
        state
      ),
      do: {:noreply, observe_limit(state, session, key, sequence, rate_limit)}

  def handle_info({:DOWN, monitor, :process, _pid, _reason}, state) do
    case Enum.find(state.measuring, fn {_key, ref} -> ref == monitor end) do
      {key, _ref} ->
        notify(state, {:claude_bridge_measurement, :finished, key})
        {:noreply, %{state | measuring: Map.delete(state.measuring, key)}}

      nil ->
        {:noreply, state}
    end
  end

  def handle_info(_other, state), do: {:noreply, state}

  defp notify(%{notify: pid}, message) when is_pid(pid), do: send(pid, message)
  defp notify(_state, _message), do: :ok

  defp shared_ready_label(%{shared_ready: {_key, label}}), do: label
  defp shared_ready_label(%{shared_ready: nil}), do: "Claude Code"

  # Learning the first identity is not evidence of a login switch. Retain the prior cutoff for that identity, without treating the unknown login as a wildcard for later accounts.
  defp attribute_local_cutoffs(state, key) do
    case Map.pop(state.cutoffs, :local_login) do
      {nil, _cutoffs} ->
        state

      {unknown, cutoffs} ->
        cutoffs = Map.update(cutoffs, key, unknown, &Map.merge(unknown, &1))
        %{state | cutoffs: cutoffs}
    end
  end

  defp current_limit(state, key) do
    now = System.os_time(:second)
    {cutoff, cutoffs} = latest_cutoff(state.cutoffs, key, now)
    limit = if cutoff > now, do: {:rate_limited, cutoff}
    {limit, %{state | cutoffs: cutoffs}}
  end

  defp latest_cutoff(cutoffs, key, now) do
    case Map.fetch(cutoffs, key) do
      {:ok, sources} ->
        {latest, expired} =
          Enum.reduce(sources, {now, []}, fn
            {source, {at, _sequence}}, {latest, expired} when at <= now ->
              {latest, [source | expired]}

            {_source, {at, _sequence}}, {latest, expired} ->
              {max(latest, at), expired}
          end)

        {latest, put_cutoffs(cutoffs, key, Map.drop(sources, expired))}

      :error ->
        {now, cutoffs}
    end
  end

  defp put_cutoffs(cutoffs, key, sources) when map_size(sources) == 0,
    do: Map.delete(cutoffs, key)

  defp put_cutoffs(cutoffs, key, sources), do: Map.put(cutoffs, key, sources)

  defp put_availability(state, key, availability) do
    cache = Map.put(state.cache, key, {availability, System.monotonic_time(:millisecond)})
    apply_availability(%{state | cache: cache}, key, availability)
  end

  defp apply_availability(state, key, {:ready, label}) do
    %{
      state
      | credential_states: Map.put(state.credential_states, key, :ready),
        ready_labels: Map.put(state.ready_labels, key, label)
    }
  end

  defp apply_availability(state, key, {:unavailable, reason, _remedy})
       when reason in @hidden_reasons do
    credential_states = Map.put(state.credential_states, key, :hidden)
    ready_labels = Map.delete(state.ready_labels, key)
    models = if other_credential_usable?(credential_states, key), do: state.models, else: :hidden

    %{
      state
      | credential_states: credential_states,
        ready_labels: ready_labels,
        usage_labels: Map.delete(state.usage_labels, key),
        models: models
    }
  end

  defp apply_availability(state, key, _unavailable) do
    %{
      state
      | credential_states: Map.put(state.credential_states, key, :transient),
        ready_labels: Map.delete(state.ready_labels, key)
    }
  end

  defp other_credential_usable?(credential_states, key) do
    credential_states
    |> Map.delete(key)
    |> Map.values()
    |> Enum.any?(&(&1 in [:ready, :transient]))
  end

  # A measurement may finish after Minga discarded its discovery. Cache its plan for the next check, but never replace the host's selected account from a background task.
  defp adopt_usage_label(state, _key, nil), do: state

  defp adopt_usage_label(state, key, usage_label) do
    state = %{state | usage_labels: Map.put(state.usage_labels, key, usage_label)}

    case Map.get(state.ready_labels, key) do
      label when label in ["Claude Code", @inconclusive_label] ->
        %{
          state
          | ready_labels: Map.put(state.ready_labels, key, usage_label),
            cache: Map.delete(state.cache, key)
        }

      _other ->
        state
    end
  end

  defp observe_limit(state, session, key, sequence, rate_limit) do
    key = Env.quota_key(key)
    now = System.os_time(:second)
    {_latest, cutoffs} = latest_cutoff(state.cutoffs, key, now)
    sources = Map.get(cutoffs, key, %{})
    source = {session, rate_limit.rate_limit_type}

    sources =
      case {Map.get(sources, source), rate_limit} do
        {{_at, prior}, _event} when sequence <= prior ->
          sources

        {_prior, %RateLimit{status: :rejected, resets_at: at}} when is_number(at) and at > now ->
          Map.put(sources, source, {at, sequence})

        {_prior, %RateLimit{status: status, rate_limit_type: window}}
        when status in [:allowed, :allowed_warning] and not is_nil(window) ->
          # Independent subprocesses have no shared order of provider observations.
          Map.delete(sources, source)

        _other ->
          sources
      end

    state = %{state | cutoffs: put_cutoffs(cutoffs, key, sources)}

    if rate_limit.rate_limit_type != nil and sequence > Map.get(state.observed_windows, key, 0) do
      windows = Map.get(state.windows, key, %{})
      windows = Map.put(state.windows, key, PlanUsage.apply_rate_limit(windows, rate_limit))
      observed_windows = Map.put(state.observed_windows, key, sequence)
      publish_windows(%{state | windows: windows, observed_windows: observed_windows}, key)
    else
      state
    end
  end

  defp reported_windows(state), do: Map.get(state.windows, state.reported_windows_key, %{})

  defp publish_windows(state, key) do
    state = %{state | reported_windows_key: key}
    report_windows(state, display_windows(state))
    state
  end

  # Minga uses rejected windows to reinterpret failures on the entire route.
  # Utilization and reset times are display data; only a request's own error can reject it.
  defp display_windows(state) do
    for window <- PlanUsage.to_list(reported_windows(state)) do
      case window do
        %{status: :rejected} -> %{window | status: :warning}
        _other -> window
      end
    end
  end

  defp report_windows(%{reporter: nil}, _windows), do: :ok

  defp report_windows(%{reporter: reporter, report_usage: report_usage}, windows) do
    report_usage.(reporter, windows)
  rescue
    _error -> :ok
  end

  defp default_report_usage(reporter, windows) do
    module = Minga.Extension.ModelRoutes

    if Code.ensure_loaded?(module) and function_exported?(module, :report_usage, 2),
      do: module.report_usage(reporter, windows)
  end

  defp report(%{reporter: nil}, _availability), do: :ok

  defp report(%{reporter: reporter, report: report}, availability) do
    report.(reporter, availability)
  rescue
    _error -> :ok
  end

  defp default_report(reporter, availability) do
    module = Minga.Extension.ModelRoutes
    if Code.ensure_loaded?(module), do: module.report_status(reporter, availability)
  end
end
