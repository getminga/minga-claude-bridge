defmodule MingaClaudeBridge.Route.AuthStatusTest do
  use ExUnit.Case, async: true

  alias MingaClaudeBridge.Route.AuthStatus

  describe "classify_json/1" do
    test "classifies signed-out payloads" do
      assert AuthStatus.classify_json(~s({"loggedIn":false,"authMethod":"none"})) == :signed_out
      assert AuthStatus.classify_json(~s({"loggedIn":false})) == :signed_out
      assert AuthStatus.classify_json(~s({"authMethod":"none"})) == :signed_out
    end

    test "public identity distinguishes organizations but not changes to the display plan" do
      account = %{
        "loggedIn" => true,
        "authMethod" => "claude.ai",
        "apiProvider" => "firstParty",
        "subscriptionType" => "max",
        "email" => "person@example.test",
        "orgId" => "org-secret-id",
        "orgName" => "Secret Org",
        "loginExpiresAt" => "2027-01-01T00:00:00Z"
      }

      assert {:identified, identity, {:signed_in, "Claude Max"}} =
               AuthStatus.classify_json(JSON.encode!(account))

      assert {:identified, ^identity, {:signed_in, "Claude Pro"}} =
               AuthStatus.classify_map(%{account | "subscriptionType" => "pro"})

      assert {:identified, other, {:signed_in, "Claude Max"}} =
               AuthStatus.classify_map(%{account | "orgId" => "another-org"})

      refute identity == other

      assert {:signed_in, "Claude Pro"} =
               AuthStatus.classify_json(
                 ~s({"loggedIn":true,"subscriptionType":"Claude Pro","email":"person@example.test"})
               )
    end

    test "classifies explicit no-entitlement signals when logged in" do
      for map <- [
            %{"loggedIn" => true, "hasSubscription" => false},
            %{"loggedIn" => true, "has_subscription" => false},
            %{"loggedIn" => true, "entitled" => false},
            %{"loggedIn" => true, "subscriptionStatus" => "canceled"},
            %{"loggedIn" => true, "subscriptionStatus" => "cancelled"},
            %{"loggedIn" => true, "subscriptionStatus" => "expired"},
            %{"loggedIn" => true, "entitlementStatus" => "inactive"},
            %{"loggedIn" => true, "subscription_status" => "none"},
            %{"loggedIn" => true, "entitlement_status" => "revoked"}
          ] do
        assert AuthStatus.classify_json(JSON.encode!(map)) == {:no_subscription, :explicit},
               "expected explicit no_subscription for #{inspect(map)}"
      end
    end

    test "classifies missing plan label or unrecognized auth state as inconclusive rather than cancelled" do
      assert AuthStatus.classify_json(~s({"loggedIn":true})) == :inconclusive

      assert AuthStatus.classify_json(~s({"loggedIn":true,"subscriptionType":""})) ==
               :inconclusive

      assert AuthStatus.classify_json(~s({"loggedIn":true,"authMethod":"claude.ai"})) ==
               :inconclusive

      assert AuthStatus.classify_json(~s({"loggedIn":true,"authMethod":"none"})) == :inconclusive
    end

    test "returns safe error tags for malformed or unrecognized payloads" do
      assert AuthStatus.classify_json("not json") == {:error, :invalid_json}
      assert AuthStatus.classify_json("[]") == {:error, :unrecognized}
      assert AuthStatus.classify_json(~s({"unexpected":true})) == {:error, :unrecognized}
    end
  end

  describe "no_entitlement_account?/1" do
    test "returns false when plan label is missing or map is empty" do
      refute AuthStatus.no_entitlement_account?(nil)
      refute AuthStatus.no_entitlement_account?(%{})
      refute AuthStatus.no_entitlement_account?(%{"email" => "person@example.test"})
      refute AuthStatus.no_entitlement_account?(%{"subscriptionType" => "Claude Pro"})
    end

    test "returns true only for explicit inactive or unentitled fields" do
      assert AuthStatus.no_entitlement_account?(%{"subscriptionStatus" => "canceled"})
      assert AuthStatus.no_entitlement_account?(%{"entitled" => false})
    end
  end

  describe "no_subscription_text?/1" do
    test "matches explicit no-subscription wording" do
      for message <- [
            "No active Claude subscription found for this account.",
            "Your subscription has been cancelled.",
            "This feature requires an active Claude Code subscription.",
            "Account does not have an active subscription.",
            "User is not entitled to Claude Code."
          ] do
        assert AuthStatus.no_subscription_text?(message),
               "expected match for #{inspect(message)}"
      end
    end

    test "rejects generic billing, credit, payment, quota, and rate-limit errors" do
      for message <- [
            "Billing error",
            "Payment failed, please update your card.",
            "Your account requires an active payment method to renew your subscription.",
            "Not entitled to extra usage credits.",
            "Credit balance is too low.",
            "Claude AI usage limit reached.",
            "Rate limit exceeded.",
            "Overloaded"
          ] do
        refute AuthStatus.no_subscription_text?(message),
               "expected no match for #{inspect(message)}"
      end

      refute AuthStatus.no_subscription_text?(nil)
    end
  end
end
