defmodule MingaClaudeBridge.StatusTest do
  use ExUnit.Case, async: true

  alias MingaClaudeBridge.{Env, Status}
  alias MingaClaudeBridge.Wire.RateLimit

  setup do
    test = self()

    status =
      start_supervised!(
        {Status,
         reporter: :reporter,
         report: fn _reporter, availability -> send(test, {:reported, availability}) end,
         report_usage: fn _reporter, windows -> send(test, {:reported_usage, windows}) end}
      )

    %{status: status}
  end

  defp usage(rate_limits), do: %{"subscription_type" => "max", "rate_limits" => rate_limits}

  defp key(token) do
    {_env, key} = Env.bind_credential(%{"CLAUDE_CODE_OAUTH_TOKEN" => token}, parent_env: %{})
    key
  end

  test "only a newer allowance for the same quota window lifts its cutoff", %{
    status: status
  } do
    key = key("test-token")
    resets_at = System.os_time(:second) + 3600
    rejection = %RateLimit{status: :rejected, resets_at: resets_at, rate_limit_type: :five_hour}
    allowance = %{rejection | status: :allowed}
    Status.rate_limit(status, key, 2, rejection)
    Status.rate_limit(status, key, 1, allowance)

    assert {:rate_limited, ^resets_at} = Status.active_limit(status, key)
    assert_receive {:reported_usage, [%{status: :warning, utilization: 1.0, resets_at: reset}]}
    assert DateTime.to_unix(reset) == resets_at
    refute_received {:reported_usage, _windows}

    Status.rate_limit(status, key, 3, %{allowance | rate_limit_type: :seven_day})
    Status.rate_limit(status, key, 4, %{allowance | rate_limit_type: nil})
    assert {:rate_limited, ^resets_at} = Status.active_limit(status, key)

    Status.rate_limit(status, key, 5, allowance)
    assert Status.active_limit(status, key) == nil
  end

  test "a get_usage answer without windows reports an empty list, so Minga clears old windows",
       %{status: status} do
    five_hour = %{"utilization" => 30, "resets_at" => nil, "locked_reason" => nil}
    :ok = Status.put_usage(status, key("test-token"), usage(%{"five_hour" => five_hour}))
    assert_receive {:reported_usage, [%{kind: "five_hour"}]}

    :ok = Status.put_usage(status, key("test-token"), usage(%{"five_hour" => nil}))
    assert_receive {:reported_usage, []}
    assert Status.plan_windows(status) == []
  end

  test "a failed usage check reports an empty list while no window is known", %{status: status} do
    :ok = Status.usage_failed(status)
    assert_receive {:reported_usage, []}
  end

  test "a failed usage check keeps known windows and reports nothing", %{status: status} do
    five_hour = %{"utilization" => 30, "resets_at" => nil, "locked_reason" => nil}
    :ok = Status.put_usage(status, key("test-token"), usage(%{"five_hour" => five_hour}))
    assert_receive {:reported_usage, [%{kind: "five_hour"}]}

    :ok = Status.usage_failed(status)
    refute_received {:reported_usage, _windows}
    assert [%{kind: "five_hour", utilization: 0.3}] = Status.plan_windows(status)
  end

  test "background usage can find a plan without changing shared account readiness",
       %{status: status} do
    signed_out = key("test-signed-out")
    ready = key("test-ready")
    :ok = Status.put(status, signed_out, {:unavailable, :not_signed_in, "Run claude auth login."})

    :ok = Status.put_usage(status, signed_out, usage(%{}))
    refute_received {:reported, {:ready, _label}}
    assert Status.usage_label(status, signed_out) == "Claude Max"

    :ok = Status.confirm_discovery(status, ready, "Claude Code", [])
    :ok = Status.put_usage(status, ready, usage(%{}))
    assert Status.usage_label(status, ready) == "Claude Max"
    assert Status.ready_label(status) == "Claude Code"
    refute_received {:reported, {:ready, _label}}

    # A ready credential whose account already named the plan keeps it.
    named = key("test-named")
    :ok = Status.put(status, named, {:ready, "Claude Pro"})
    :ok = Status.put_usage(status, named, usage(%{}))
    refute_received {:reported, {:ready, _label}}
  end

  test "confirmed signed-out and no-subscription statuses clear models, while transient errors keep them",
       %{status: status} do
    models = [%{"value" => "sonnet", "displayName" => "Sonnet"}]
    :ok = Status.put_models(status, models)
    :ok = Status.put(status, :cred, {:ready, "Claude Pro"})

    :ok = Status.put(status, :cred, {:unavailable, :unreachable, "Timed out"})
    assert Status.models(status) == models

    :ok = Status.put(status, :cred, {:unavailable, :not_signed_in, "Run claude auth login."})
    assert Status.models(status) == :hidden

    :ok = Status.put_models(status, models)
    :ok = Status.put(status, :cred, {:ready, "Claude Pro"})
    :ok = Status.no_subscription(status, :cred, "Manage your subscription, then re-check.")
    assert Status.models(status) == :hidden
    assert_receive {:reported, {:unavailable, :no_subscription, remedy}}
    refute remedy =~ "claude auth login"
  end

  test "a ready credential returning empty models stays distinct from :hidden", %{status: status} do
    :ok = Status.put(status, :cred, {:unavailable, :not_signed_in, "Run claude auth login."})
    assert Status.models(status) == :hidden

    :ok = Status.put_models(status, [])
    :ok = Status.put(status, :cred, {:ready, "Claude Pro"})
    assert Status.models(status) == []
  end

  test "signing out one credential does not clear models while another credential is ready", %{
    status: status
  } do
    models = [%{"value" => "sonnet", "displayName" => "Sonnet"}]
    :ok = Status.put_models(status, models)
    :ok = Status.put(status, :active, {:ready, "Claude Pro"})
    :ok = Status.put(status, :stale, {:unavailable, :not_signed_in, "Run claude auth login."})
    assert Status.models(status) == models
  end

  test "a transient failure on the active credential prevents a stale sign-out from clearing models",
       %{status: status} do
    models = [%{"value" => "sonnet", "displayName" => "Sonnet"}]
    :ok = Status.put_models(status, models)
    :ok = Status.put(status, :active, {:ready, "Claude Pro"})
    :ok = Status.put(status, :active, {:unavailable, :unreachable, "Timed out"})
    :ok = Status.put(status, :stale, {:unavailable, :not_signed_in, "Run claude auth login."})
    assert Status.models(status) == models
  end

  test "no_subscription for a stale credential does not report route-wide while another credential is ready",
       %{status: status} do
    models = [%{"value" => "sonnet", "displayName" => "Sonnet"}]
    :ok = Status.put_models(status, models)
    :ok = Status.put(status, :active, {:ready, "Claude Pro"})
    :ok = Status.no_subscription(status, :stale, "Manage your subscription, then re-check.")

    refute_received {:reported, {:unavailable, :no_subscription, _remedy}}
    assert Status.models(status) == models
  end
end
