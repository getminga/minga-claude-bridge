defmodule MingaClaudeBridge.StatusTest do
  use ExUnit.Case, async: true

  alias MingaClaudeBridge.Status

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

  test "a get_usage answer without windows reports an empty list, so Minga clears old windows",
       %{status: status} do
    five_hour = %{"utilization" => 30, "resets_at" => nil, "locked_reason" => nil}
    :ok = Status.put_usage(status, :key, usage(%{"five_hour" => five_hour}))
    assert_receive {:reported_usage, [%{kind: "five_hour"}]}

    :ok = Status.put_usage(status, :key, usage(%{"five_hour" => nil}))
    assert_receive {:reported_usage, []}
    assert Status.plan_windows(status) == []
  end

  test "a failed usage check reports an empty list while no window is known", %{status: status} do
    :ok = Status.usage_failed(status)
    assert_receive {:reported_usage, []}
  end

  test "a failed usage check keeps known windows and reports nothing", %{status: status} do
    five_hour = %{"utilization" => 30, "resets_at" => nil, "locked_reason" => nil}
    :ok = Status.put_usage(status, :key, usage(%{"five_hour" => five_hour}))
    assert_receive {:reported_usage, [%{kind: "five_hour"}]}

    :ok = Status.usage_failed(status)
    refute_received {:reported_usage, _windows}
    assert [%{kind: "five_hour", utilization: 0.3}] = Status.plan_windows(status)
  end

  test "the plan named by usage becomes the ready label only for a credential that was ready",
       %{status: status} do
    :ok =
      Status.put(status, :signed_out, {:unavailable, :not_signed_in, "Run claude auth login."})

    :ok = Status.put_usage(status, :signed_out, usage(%{}))
    refute_received {:reported, {:ready, _label}}
    assert Status.usage_label(status, :signed_out) == "Claude Max"

    :ok = Status.put(status, :ready, {:ready, "Claude Code"})
    :ok = Status.put_usage(status, :ready, usage(%{}))
    assert_receive {:reported, {:ready, "Claude Max"}}

    # A ready credential whose account already named the plan keeps it.
    :ok = Status.put(status, :named, {:ready, "Claude Pro"})
    :ok = Status.put_usage(status, :named, usage(%{}))
    refute_received {:reported, {:ready, _label}}
  end

  test "an inconclusive ready label upgrades when usage reports the plan", %{status: status} do
    :ok = Status.put(status, :inc, {:ready, "Claude Code (check inconclusive)"})
    :ok = Status.put_usage(status, :inc, usage(%{}))
    assert_receive {:reported, {:ready, "Claude Max"}}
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
