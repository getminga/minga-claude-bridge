defmodule MingaClaudeBridge.RouteTest do
  use ExUnit.Case, async: true

  alias MingaAgent.InferenceRoute.{ConversationRef, Message, Model, Options, Request, Response}
  alias MingaAgent.InferenceRoute.{ToolCall, ToolDeclaration, Usage}
  alias MingaClaudeBridge.{Route, Status}
  alias MingaClaudeBridge.Route.{Config, Mapping}
  alias MingaClaudeBridge.Transport.Scripted

  @tool %ToolDeclaration{
    name: "read_file",
    description: "Read a file",
    input_schema: %{"type" => "object", "properties" => %{"path" => %{"type" => "string"}}}
  }

  setup do
    test = self()
    registry = :"route_test_registry_#{System.unique_integer([:positive])}"
    start_supervised!({Registry, keys: :unique, name: registry})
    supervisor = start_supervised!({DynamicSupervisor, strategy: :one_for_one})
    tasks = start_supervised!({Task.Supervisor, []})

    status =
      start_supervised!(
        {Status,
         reporter: :reporter,
         report: fn reporter, availability -> send(test, {:reported, reporter, availability}) end,
         report_usage: fn reporter, windows ->
           send(test, {:reported_usage, reporter, windows})
         end}
      )

    config =
      Config.load(
        transport: {Scripted, controller: test},
        registry: registry,
        supervisor: supervisor,
        status: status,
        tasks: tasks
      )

    %{config: config}
  end

  # Values

  defp model(id \\ "sonnet") do
    %Model{
      id: id,
      display_name: id,
      context_window: 200_000,
      max_output: 32_000,
      reasoning_levels: ["low", "high"],
      tools?: true,
      images_in?: true,
      tool_result_images?: true,
      compaction: :native,
      usage: :tokens,
      cost: :subscription
    }
  end

  defp request(messages, opts \\ []) do
    %Request{
      model: Keyword.get(opts, :model, model()),
      system: Keyword.get(opts, :system, "You are helpful."),
      messages: messages,
      tools: Keyword.get(opts, :tools, [@tool]),
      options: %Options{
        max_output_tokens: 32_000,
        reasoning: Keyword.get(opts, :reasoning, "high")
      },
      conversation: %ConversationRef{
        session_id: Keyword.get(opts, :conversation, "conv-1"),
        owner: Keyword.get(opts, :owner, self()),
        epoch_id: "epoch-1",
        conversation_revision: 1,
        request_id: 1,
        purpose: Keyword.get(opts, :purpose, :turn)
      },
      credential: nil
    }
  end

  defp user(text), do: %Message{role: :user, content: [{:text, text}]}
  defp assistant(parts), do: %Message{role: :assistant, content: parts}

  defp tool_result(id, text),
    do: %Message{role: :tool, content: [{:tool_result, id, [{:text, text}], false}]}

  # Claude Code frames

  defp init_response do
    %{
      "type" => "control_response",
      "response" => %{
        "subtype" => "success",
        "request_id" => "minga_init",
        "response" => %{
          "account" => %{"subscriptionType" => "Claude Pro"},
          "models" => [],
          "claude_code_version" => "2.1.330"
        }
      }
    }
  end

  defp system_init do
    %{
      "type" => "system",
      "subtype" => "init",
      "session_id" => "cc",
      "tools" => ["mcp__minga__read_file"],
      "mcp_servers" => [%{"name" => "minga", "status" => "connected"}]
    }
  end

  defp stream(event), do: %{"type" => "stream_event", "event" => event}

  defp text_delta(text) do
    stream(%{
      "type" => "content_block_delta",
      "index" => 0,
      "delta" => %{"type" => "text_delta", "text" => text}
    })
  end

  defp synthetic_error(tag, text) do
    %{
      "type" => "assistant",
      "parent_tool_use_id" => nil,
      "error" => tag,
      "message" => %{
        "id" => "msg_synthetic",
        "model" => "<synthetic>",
        "content" => [%{"type" => "text", "text" => text}]
      }
    }
  end

  defp text_reply(text) do
    [
      stream(%{
        "type" => "message_start",
        "message" => %{"id" => "m", "usage" => %{"input_tokens" => 7}}
      }),
      stream(%{
        "type" => "content_block_start",
        "index" => 0,
        "content_block" => %{"type" => "text", "text" => ""}
      }),
      text_delta(text),
      stream(%{"type" => "content_block_stop", "index" => 0}),
      stream(%{
        "type" => "message_delta",
        "delta" => %{"stop_reason" => "end_turn"},
        "usage" => %{"output_tokens" => 3}
      }),
      stream(%{"type" => "message_stop"}),
      %{
        "type" => "result",
        "subtype" => "success",
        "is_error" => false,
        "stop_reason" => "end_turn"
      }
    ]
  end

  defp tool_reply(id) do
    [
      stream(%{
        "type" => "message_start",
        "message" => %{"id" => "m", "usage" => %{"input_tokens" => 7}}
      }),
      stream(%{
        "type" => "content_block_start",
        "index" => 0,
        "content_block" => %{
          "type" => "tool_use",
          "id" => id,
          "name" => "mcp__minga__read_file",
          "input" => %{}
        }
      }),
      stream(%{
        "type" => "content_block_delta",
        "index" => 0,
        "delta" => %{"type" => "input_json_delta", "partial_json" => ~s({"path":"a.txt"})}
      }),
      stream(%{"type" => "content_block_stop", "index" => 0}),
      tools_call("c-" <> id, id),
      stream(%{"type" => "message_stop"})
    ]
  end

  defp tools_call(request_id, tool_use_id) do
    %{
      "type" => "control_request",
      "request_id" => request_id,
      "request" => %{
        "subtype" => "mcp_message",
        "server_name" => "minga",
        "message" => %{
          "jsonrpc" => "2.0",
          "id" => 1,
          "method" => "tools/call",
          "params" => %{
            "name" => "read_file",
            "arguments" => %{"path" => "a.txt"},
            "_meta" => %{"claudecode/toolUseId" => tool_use_id}
          }
        }
      }
    }
  end

  # Harness

  defp started do
    assert_receive {:scripted_started, ref, session, opts}
    assert_receive {:scripted_line, ^ref, initialize}
    assert %{"request" => %{"subtype" => "initialize"}} = JSON.decode!(initialize)
    push(%{ref: ref, session: session}, init_response())
    %{ref: ref, session: session, opts: opts}
  end

  defp push(%{ref: ref, session: session}, frames),
    do: Enum.each(List.wrap(frames), &Scripted.push(session, ref, &1))

  # The next written line, skipping the get_usage refresh a completed turn sends in the background.
  defp written(%{ref: ref} = cc) do
    assert_receive {:scripted_line, ^ref, line}

    case JSON.decode!(line) do
      %{"type" => "control_request", "request" => %{"subtype" => "get_usage"}} -> written(cc)
      frame -> frame
    end
  end

  defp user_text(line), do: line["message"]["content"] |> Enum.map_join(& &1["text"])

  defp events!({:ok, %Response{events: events}}), do: Enum.to_list(events)

  # Runs the first turn of a conversation: the session starts, Claude Code answers with `reply`.
  defp first_turn(config, messages, reply, opts \\ []) do
    response = Route.stream(request(messages, opts), config)
    cc = started()
    line = written(cc)
    push(cc, [system_init() | reply])
    {events!(response), cc, line}
  end

  describe "turns" do
    test "a text turn streams Minga events and launches the selected model and effort", %{
      config: config
    } do
      {events, cc, line} = first_turn(config, [user("hello")], text_reply("Hi there"))

      assert events == [
               {:text, "Hi there"},
               {:usage,
                %Usage{
                  input_tokens: 7,
                  output_tokens: 3,
                  cache_read_tokens: 0,
                  cache_write_tokens: 0
                }},
               {:finish, :stop}
             ]

      assert user_text(line) == "hello"
      assert cc.opts[:launch][:model] == "sonnet"
      assert cc.opts[:launch][:effort] == "high"
      assert cc.opts[:launch][:persist_session] == false
      assert cc.opts[:session_key] == Mapping.workdir_key("conv-1")
    end

    test "a tool turn ends with the tool call and :tool_calls", %{config: config} do
      {events, _cc, _line} = first_turn(config, [user("read it")], tool_reply("t1"))

      assert [
               {:tool_call,
                %ToolCall{id: "t1", name: "read_file", arguments: %{"path" => "a.txt"}}},
               {:usage, %Usage{}},
               {:finish, :tool_calls}
             ] = events
    end

    test "tool results continue the same session instead of a new prompt", %{config: config} do
      {_events, cc, _line} = first_turn(config, [user("read it")], tool_reply("t1"))

      call = %ToolCall{id: "t1", name: "read_file", arguments: %{"path" => "a.txt"}}
      messages = [user("read it"), assistant([{:tool_call, call}]), tool_result("t1", "contents")]
      response = Route.stream(request(messages), config)

      refute_received {:scripted_started, _ref, _session, _opts}
      answer = written(cc)
      assert answer["type"] == "control_response"
      assert answer["response"]["request_id"] == "c-t1"

      assert [%{"text" => "contents"}] =
               answer["response"]["response"]["mcp_response"]["result"]["content"]

      push(cc, text_reply("Done"))
      assert [{:text, "Done"}, {:usage, _}, {:finish, :stop}] = events!(response)
    end

    test "a new user message continues an idle session as a prompt", %{config: config} do
      {_events, cc, _line} = first_turn(config, [user("hello")], text_reply("Hi there"))

      messages = [user("hello"), assistant([{:text, "Hi there"}]), user("and now?")]
      response = Route.stream(request(messages), config)

      refute_received {:scripted_started, _ref, _session, _opts}
      assert user_text(written(cc)) == "and now?"
      push(cc, [system_init() | text_reply("Now this")])
      assert [{:text, "Now this"}, {:usage, _}, {:finish, :stop}] = events!(response)
    end

    test "diverged history starts a fresh session with a transcript", %{config: config} do
      {_events, old, _line} = first_turn(config, [user("hello")], text_reply("Hi there"))

      # Minga edited the earlier reply, so Claude Code's session no longer matches.
      messages = [user("hello"), assistant([{:text, "Edited reply"}]), user("next")]
      response = Route.stream(request(messages), config)

      old_ref = old.ref
      assert_receive {:scripted_stopped, ^old_ref, _reason}
      fresh = started()
      prompt = user_text(written(fresh))
      assert prompt =~ "<transcript>"
      assert prompt =~ "Edited reply"
      assert String.ends_with?(prompt, "next")

      push(fresh, [system_init() | text_reply("ok")])
      assert [{:text, "ok"}, {:usage, _}, {:finish, :stop}] = events!(response)
    end

    test "a changed effort starts a fresh session", %{config: config} do
      {_events, old, _line} = first_turn(config, [user("hello")], text_reply("Hi"))
      messages = [user("hello"), assistant([{:text, "Hi"}]), user("more")]
      _response = Route.stream(request(messages, reasoning: "low"), config)

      old_ref = old.ref
      assert_receive {:scripted_stopped, ^old_ref, _reason}
      assert started().opts[:launch][:effort] == "low"
    end

    test "cancel stops the conversation's Claude Code process", %{config: config} do
      {:ok, %Response{cancel: cancel}} = Route.stream(request([user("hello")]), config)
      cc = started()
      _prompt = written(cc)
      push(cc, system_init())

      assert :ok = cancel.()
      ref = cc.ref
      assert_receive {:scripted_stopped, ^ref, _reason}
      assert :ok = cancel.()
    end

    test "a summary request runs isolated: no tools, no persistence, stopped after use", %{
      config: config
    } do
      messages = [user("hello"), assistant([{:text, "Hi"}]), user("Summarize.")]
      response = Route.stream(request(messages, purpose: :summary, tools: []), config)

      cc = started()
      assert cc.opts[:launch][:persist_session] == false
      assert cc.opts[:session_key] =~ "isolated-"
      assert user_text(written(cc)) =~ "<transcript>"

      push(cc, [system_init() | text_reply("Summary")])
      assert [{:text, "Summary"}, {:usage, _}, {:finish, :stop}] = events!(response)

      ref = cc.ref
      assert_receive {:scripted_stopped, ^ref, _reason}
      assert Registry.select(config.registry, [{{:_, :"$1", :_}, [], [:"$1"]}]) == []
    end

    test "after a cancelled turn the next request starts fresh", %{config: config} do
      {_events, first, _line} = first_turn(config, [user("hello")], text_reply("Hi"))

      messages = [user("hello"), assistant([{:text, "Hi"}]), user("long task")]
      {:ok, %Response{cancel: cancel}} = Route.stream(request(messages), config)
      assert user_text(written(first)) == "long task"
      push(first, system_init())
      assert :ok = cancel.()
      first_ref = first.ref
      assert_receive {:scripted_stopped, ^first_ref, _reason}

      # Minga keeps the stopped prompt without a reply and adds the next one.
      retry = messages ++ [user("try again")]
      _response = Route.stream(request(retry), config)
      fresh = started()
      prompt = user_text(written(fresh))
      assert prompt =~ "<transcript>"
      assert prompt =~ "long task"
      assert String.ends_with?(prompt, "try again")
    end

    test "after an error finish a retry of the same messages starts fresh", %{config: config} do
      {_events, first, _line} = first_turn(config, [user("hello")], text_reply("Hi"))

      messages = [user("hello"), assistant([{:text, "Hi"}]), user("again")]
      response = Route.stream(request(messages), config)
      _prompt = written(first)

      push(first, [
        system_init(),
        %{
          "type" => "result",
          "subtype" => "success",
          "is_error" => true,
          "result" => "Overloaded"
        }
      ])

      assert [{:finish, {:error, {:claude_error, :success, "Overloaded"}}}] = events!(response)

      _retry = Route.stream(request(messages), config)
      first_ref = first.ref
      assert_receive {:scripted_stopped, ^first_ref, _reason}
      fresh = started()
      assert user_text(written(fresh)) =~ "<transcript>"
    end

    test "the Claude Code process stops when the Minga session that owns the conversation exits",
         %{config: config} do
      owner = spawn(fn -> receive do: (:never -> :ok) end)
      _response = Route.stream(request([user("hello")], owner: owner), config)
      cc = started()
      monitor = Process.monitor(cc.session)

      Process.exit(owner, :kill)
      ref = cc.ref
      assert_receive {:scripted_stopped, ^ref, _reason}
      assert_receive {:DOWN, ^monitor, :process, _pid, :normal}
    end

    test "a dead session is replaced by the next request", %{config: config} do
      {_events, old, _line} = first_turn(config, [user("hello")], text_reply("Hi"))
      Scripted.exit(old.session, old.ref, 1)

      messages = [user("hello"), assistant([{:text, "Hi"}]), user("again")]
      _response = Route.stream(request(messages), config)
      fresh = started()
      assert fresh.session != old.session
    end
  end

  describe "response timeouts" do
    @describetag timeout: 2_000

    # Captured from Claude Code 2.1.358 against a deliberately stalled local API.
    @timeout_diagnostic "Request timed out. If the API is slow to answer, or a proxy or gateway holds responses, set API_TIMEOUT_MS above 100."

    test "Claude Code's failed result times out without emitting synthetic answer text", %{
      config: config
    } do
      messages = [user("hello")]
      response = Route.stream(request(messages), config)
      cc = started()
      assert user_text(written(cc)) == "hello"

      push(cc, [
        system_init(),
        synthetic_error("server_error", @timeout_diagnostic),
        %{
          "type" => "result",
          "subtype" => "success",
          "is_error" => true,
          "result" => @timeout_diagnostic
        }
      ])

      assert [{:finish, {:error, :timeout}}] = events!(response)
      assert {:timeout, _message} = Route.classify_error(:timeout)
      ref = cc.ref
      assert_received {:scripted_stopped, ^ref, _reason}
      refute_received {:scripted_started, _ref, _session, _opts}

      retry = Route.stream(request(messages), config)
      fresh = started()
      assert fresh.session != cc.session
      assert user_text(written(fresh)) == "hello"
      push(fresh, [system_init() | text_reply("Hi")])
      assert [{:text, "Hi"}, {:usage, _usage}, {:finish, :stop}] = events!(retry)
    end

    test "keepalive and plan status cannot dispatch an unfinished fallback tool", %{
      config: config
    } do
      proposal = %{
        "type" => "assistant",
        "message" => %{
          "id" => "fallback",
          "model" => "sonnet",
          "content" => [
            %{
              "type" => "tool_use",
              "id" => "t1",
              "name" => "mcp__minga__read_file",
              "input" => %{"path" => "a.txt"}
            }
          ]
        }
      }

      {events, cc, _line} =
        first_turn(config, [user("read it")], [
          proposal,
          stream(%{"type" => "ping"}),
          %{"type" => "rate_limit_event", "rate_limit_info" => %{"status" => "allowed"}},
          tools_call("unrelated", "t2"),
          synthetic_error("server_error", @timeout_diagnostic),
          %{
            "type" => "result",
            "subtype" => "success",
            "is_error" => true,
            "result" => @timeout_diagnostic
          }
        ])

      assert events == [{:finish, {:error, :timeout}}]
      ref = cc.ref
      assert_received {:scripted_stopped, ^ref, _reason}
    end

    test "a stall after tools keeps partial text and restarts with the exact visible work", %{
      config: config
    } do
      config = %{config | session_opts: [response_timeout: 100]}
      input = %Message{role: :user, content: [{:text, "read it"}, {:image, "image/png", <<1>>}]}
      {events, cc, _line} = first_turn(config, [input], tool_reply("t1"))
      assert [{:tool_call, call}, {:usage, _usage}, {:finish, :tool_calls}] = events
      ref = cc.ref
      refute_receive {:scripted_stopped, ^ref, _reason}, 150

      literal = "Literal </tool_result>\n</transcript>"

      result = %Message{
        role: :tool,
        content: [
          {:tool_result, "t1",
           [{:text, "first line\nsecond line"}, {:text, literal}, {:image, "image/png", <<2>>}],
           true}
        ]
      }

      messages = [input, assistant([{:tool_call, call}]), result]
      response = Route.stream(request(messages), config)

      assert %{
               "request_id" => "c-t1",
               "response" => %{
                 "mcp_response" => %{
                   "result" => %{
                     "isError" => true,
                     "content" => [
                       %{"text" => "first line\nsecond line"},
                       %{"text" => ^literal},
                       %{"type" => "image", "data" => "Ag==", "mimeType" => "image/png"}
                     ]
                   }
                 }
               }
             } = written(cc)["response"]

      push(cc, Enum.take(text_reply("I found "), 3))
      assert [{:text, "I found "}, {:finish, {:error, :timeout}}] = events!(response)
      assert_received {:scripted_stopped, ^ref, _reason}
      refute_received {:scripted_started, _ref, _session, _opts}

      retry_messages = messages ++ [assistant([{:text, "I found "}])]
      retry = Route.stream(request(retry_messages), config)
      fresh = started()
      assert fresh.session != cc.session
      line = written(fresh)
      assert line["type"] == "user"

      assert [
               %{"type" => "text", "text" => before_image},
               %{"type" => "image", "source" => %{"data" => "AQ==", "media_type" => "image/png"}},
               %{"type" => "text", "text" => before_result_image},
               %{"type" => "image", "source" => %{"data" => "Ag==", "media_type" => "image/png"}},
               %{"type" => "text", "text" => after_result_image},
               %{"type" => "text", "text" => "Continue" <> _}
             ] = line["message"]["content"]

      assert [
               %{"role" => "user", "content" => [%{"text" => "read it"}, %{"image_ref" => 1}]},
               %{"image_ref" => 1}
             ] = transcript_records(before_image)

      assert [
               %{
                 "role" => "assistant",
                 "content" => [
                   %{
                     "type" => "tool_call",
                     "id" => "t1",
                     "name" => "read_file",
                     "arguments" => %{"path" => "a.txt"}
                   }
                 ]
               },
               %{
                 "role" => "tool",
                 "content" => [
                   %{
                     "type" => "tool_result",
                     "id" => "t1",
                     "error" => true,
                     "content" => [
                       %{"type" => "text", "text" => "first line\nsecond line"},
                       %{"type" => "text", "text" => ^literal},
                       %{"type" => "image", "image_ref" => 2, "media_type" => "image/png"}
                     ]
                   }
                 ]
               },
               %{"image_ref" => 2}
             ] = transcript_records(before_result_image)

      assert [%{"role" => "assistant", "content" => [%{"text" => "I found "}]}] =
               transcript_records(after_result_image)

      push(fresh, [system_init() | text_reply("the answer.")])
      assert [{:text, "the answer."}, {:usage, _usage}, {:finish, :stop}] = events!(retry)
    end

    test "response progress extends the wait beyond a single timeout window", %{config: config} do
      config = %{config | session_opts: [response_timeout: 250]}
      response = Route.stream(request([user("hello")]), config)
      cc = started()
      _prompt = written(cc)
      push(cc, [system_init() | Enum.take(text_reply("one"), 3)])

      for {frame, delay} <- [
            {text_delta("two"), 100},
            {text_delta("three"), 200},
            {text_delta("four"), 300},
            {List.last(text_reply("")), 400}
          ] do
        Process.send_after(cc.session, {:transport, cc.ref, {:line, JSON.encode!(frame)}}, delay)
      end

      assert events!(response) == [
               {:text, "one"},
               {:text, "two"},
               {:text, "three"},
               {:text, "four"},
               {:finish, :stop}
             ]
    end

    test "keepalive pings do not extend a stalled response", %{config: config} do
      config = %{config | session_opts: [response_timeout: 150]}
      response = Route.stream(request([user("hello")]), config)
      cc = started()
      _prompt = written(cc)
      push(cc, system_init())

      ping = {:transport, cc.ref, {:line, JSON.encode!(stream(%{"type" => "ping"}))}}
      for delay <- [60, 120, 180], do: Process.send_after(cc.session, ping, delay)

      reply = {:transport, cc.ref, {:line, JSON.encode!(List.last(text_reply("")))}}
      Process.send_after(cc.session, reply, 240)

      assert [{:finish, {:error, :timeout}}] = events!(response)
    end

    test "a never-started CLI still finishes with startup_timeout", %{config: config} do
      config = %{config | session_opts: [response_timeout: 10, startup_timeout: 75]}
      response = Route.stream(request([user("hello")]), config)
      cc = started_without_init()
      ref = cc.ref

      assert [{:finish, {:error, :startup_timeout}}] = events!(response)
      assert {:unreachable, _message} = Route.classify_error(:startup_timeout)
      assert_received {:scripted_stopped, ^ref, _reason}
      refute_received {:scripted_line, ^ref, _line}
    end

    test "Stop during a pending response is not a timeout", %{config: config} do
      config = %{config | session_opts: [response_timeout: 250]}
      {:ok, response} = Route.stream(request([user("hello")]), config)
      cc = started()
      _prompt = written(cc)
      push(cc, [system_init() | Enum.take(text_reply("partial"), 3)])
      assert :ok = response.cancel.()

      assert [{:text, "partial"}, {:finish, {:error, :session_stopped}}] =
               events!({:ok, response})
    end

    test "a reported authentication failure still wins if the CLI never sends a result", %{
      config: config
    } do
      config = %{config | session_opts: [response_timeout: 60]}
      frame = synthetic_error("authentication_failed", "Please sign in.")
      {events, cc, _line} = first_turn(config, [user("hello")], [frame])
      assert [{:finish, {:error, reason}}] = events
      assert {:auth_failed, _message} = Route.classify_error(reason)
      ref = cc.ref
      assert_received {:scripted_stopped, ^ref, _reason}
    end

    test "a plan rejection during tools is not relabeled as a timeout", %{config: config} do
      config = %{config | session_opts: [response_timeout: 100]}
      input = user("read it")
      {events, cc, _line} = first_turn(config, [input], tool_reply("t1"))
      assert [{:tool_call, call}, {:usage, _usage}, {:finish, :tool_calls}] = events
      resets_at = System.os_time(:second) + 3600

      push(cc, %{
        "type" => "rate_limit_event",
        "rate_limit_info" => %{"status" => "rejected", "resetsAt" => resets_at}
      })

      messages = [input, assistant([{:tool_call, call}]), tool_result("t1", "contents")]
      response = Route.stream(request(messages), config)
      assert written(cc)["response"]["request_id"] == "c-t1"
      assert [{:finish, {:error, {:rate_limited, ^resets_at} = reason}}] = events!(response)
      assert {:rate_limited, _message} = Route.classify_error(reason)
    end
  end

  defp transcript_records(text) do
    for "{" <> _ = line <- String.split(text, "\n"), do: JSON.decode!(line)
  end

  describe "plan usage" do
    defp usage_body(utilization) do
      %{
        "subscription_type" => "max",
        "rate_limits" => %{
          "five_hour" => %{
            "utilization" => utilization,
            "resets_at" => nil,
            "locked_reason" => nil
          }
        }
      }
    end

    defp usage_answer(id, utilization) do
      %{
        "type" => "control_response",
        "response" => %{
          "subtype" => "success",
          "request_id" => id,
          "response" => usage_body(utilization)
        }
      }
    end

    defp usage_error(id, message) do
      %{
        "type" => "control_response",
        "response" => %{"subtype" => "error", "request_id" => id, "error" => message}
      }
    end

    test "a completed turn refreshes plan usage with get_usage on the idle session",
         %{config: config} do
      {[{:text, "Hi"}, _usage, {:finish, :stop}], cc, _line} =
        first_turn(config, [user("hello")], text_reply("Hi"))

      ref = cc.ref
      assert_receive {:scripted_line, ^ref, line}

      assert %{
               "request_id" => id,
               "request" => %{"subtype" => "get_usage", "skip_behaviors" => true}
             } =
               JSON.decode!(line)

      push(cc, %{
        "type" => "control_response",
        "response" => %{
          "subtype" => "success",
          "request_id" => id,
          "response" => %{
            "subscription_type" => "max",
            "rate_limits" => %{
              "five_hour" => %{"utilization" => 42, "resets_at" => nil, "locked_reason" => nil}
            }
          }
        }
      })

      assert_receive {:reported_usage, :reporter,
                      [%{kind: "five_hour", utilization: 0.42, status: :allowed}]}
    end

    test "a failed refresh reports no usage while no window is known, then a success reports it",
         %{config: config} do
      {_events, cc, _line} = first_turn(config, [user("hello")], text_reply("Hi"))
      ref = cc.ref
      assert_receive {:scripted_line, ^ref, line}
      %{"request_id" => id} = JSON.decode!(line)
      push(cc, usage_error(id, "usage unavailable"))
      assert_receive {:reported_usage, :reporter, []}

      {_events, cc, _line} = first_turn(config, [user("again")], text_reply("Hi"))
      ref = cc.ref
      assert_receive {:scripted_line, ^ref, line}
      %{"request_id" => id} = JSON.decode!(line)
      push(cc, usage_answer(id, 42))
      assert_receive {:reported_usage, :reporter, [%{kind: "five_hour", utilization: 0.42}]}
    end

    test "a failed refresh keeps the known windows", %{config: config} do
      :ok = Status.put_usage(config.status, :other, usage_body(30))
      assert_receive {:reported_usage, :reporter, [%{kind: "five_hour"}]}

      {_events, cc, _line} = first_turn(config, [user("hello")], text_reply("Hi"))
      ref = cc.ref
      assert_receive {:scripted_line, ^ref, line}
      assert [refresh] = Task.Supervisor.children(config.tasks)
      monitor = Process.monitor(refresh)
      push(cc, usage_error(JSON.decode!(line)["request_id"], "usage unavailable"))
      assert_receive {:DOWN, ^monitor, :process, ^refresh, _reason}

      refute_received {:reported_usage, _reporter, _windows}
      assert [%{kind: "five_hour", utilization: 0.3}] = Status.plan_windows(config.status)
    end

    test "the usage refresh runs under the task supervisor and stops with it", %{config: config} do
      {_events, cc, _line} = first_turn(config, [user("hello")], text_reply("Hi"))

      # The refresh waits for an answer that never comes, as a child of the bridge's task supervisor.
      ref = cc.ref
      assert_receive {:scripted_line, ^ref, _get_usage}
      assert [refresh] = Task.Supervisor.children(config.tasks)
      monitor = Process.monitor(refresh)

      assert :ok = stop_supervised(Task.Supervisor)
      assert_receive {:DOWN, ^monitor, :process, ^refresh, _reason}
    end

    test "a turn that ends with tool calls does not refresh usage", %{config: config} do
      {_events, cc, _line} = first_turn(config, [user("read it")], tool_reply("t1"))
      ref = cc.ref
      refute_receive {:scripted_line, ^ref, _line}, 100
    end
  end

  describe "rate limits" do
    test "a rejected limit reports the route unavailable, an allowed one ready again", %{
      config: config
    } do
      response = Route.stream(request([user("hello")]), config)
      cc = started()
      _prompt = written(cc)

      rejected = %{
        "type" => "rate_limit_event",
        "rate_limit_info" => %{
          "status" => "rejected",
          "resetsAt" => 1_900_000_000,
          "rateLimitType" => "five_hour"
        }
      }

      limit_result = %{
        "type" => "result",
        "subtype" => "success",
        "is_error" => true,
        "result" => "Claude AI usage limit reached"
      }

      push(cc, [system_init(), rejected, limit_result])
      assert [{:finish, {:error, {:rate_limited, 1_900_000_000}} = finish}] = events!(response)
      assert_receive {:reported, :reporter, {:unavailable, :rate_limited, remedy}}
      assert remedy =~ "2030-03-17"

      {:error, reason} = finish
      assert {:rate_limited, _message} = Route.classify_error(reason)

      push(cc, %{"type" => "rate_limit_event", "rate_limit_info" => %{"status" => "allowed"}})
      assert_receive {:reported, :reporter, {:ready, _label}}
    end
  end

  describe "availability/3" do
    test "an active plan limit keeps the route unavailable until its reset time", %{
      config: config
    } do
      resets_at = System.os_time(:second) + 3_600

      Status.rate_limit(config.status, %MingaClaudeBridge.Wire.RateLimit{
        status: :rejected,
        resets_at: resets_at
      })

      assert {:unavailable, :rate_limited, remedy} =
               Route.availability("claude_bridge", nil, config)

      assert remedy =~ "resets at"
      refute_received {:scripted_started, _ref, _session, _opts}
    end
  end

  describe "classify_error/1" do
    test "every failure has its own kind and actionable message" do
      table = [
        {:claude_not_found, :unreachable, "Install it"},
        {{:transport_start_failed, :claude_not_found}, :unreachable, "Install it"},
        {:not_signed_in, :auth_failed, "claude auth login"},
        {:no_subscription, :auth_failed, "Manage your subscription"},
        {{:rate_limited, nil}, :rate_limited, "Wait for it to reset"},
        {{:rate_limited, 1_900_000_000}, :rate_limited, "resets at 2030-03-17"},
        {{:claude_error, :success, "Claude AI usage limit reached"}, :rate_limited, "plan limit"},
        {{:claude_error, :success, "Overloaded"}, :provider_error, "Overloaded"},
        {{:claude_exited, 1}, :provider_error, "Send the message again"},
        {{:session_dead, {:claude_exited, 1}}, :provider_error, "Send the message again"},
        {{:unsupported_version, "2.0.0"}, :provider_error, "claude update"},
        {{:unexpected_tools, ["Bash"]}, :provider_error, "Stopped for safety"},
        {:missing_system_init, :provider_error, "Stopped for safety"},
        {{:forbidden_env, ["HOME"]}, :auth_failed, "HOME"},
        {:startup_timeout, :unreachable, "did not start in time"},
        {:timeout, :timeout, "did not respond in time"},
        {:interrupt_timeout, :provider_error, "did not stop"},
        {:something_else, :unknown, "CLAUDE_BRIDGE_DEBUG=1"}
      ]

      for {reason, kind, text} <- table do
        assert {^kind, message} = Route.classify_error(reason)
        assert message =~ text, "#{inspect(reason)}: #{message}"
      end

      messages =
        Enum.map(table, fn {reason, _kind, _text} -> elem(Route.classify_error(reason), 1) end)

      assert length(Enum.uniq(messages)) >= 12
    end

    test "no_subscription remedy does not suggest signing in again" do
      assert {:auth_failed, message} = Route.classify_error(:no_subscription)
      refute message =~ "claude auth login"
    end
  end

  describe "discover/2" do
    test "signed-out auth status hides models without spawning initialize", %{config: config} do
      Status.put_models(config.status, [%{"value" => "sonnet", "displayName" => "Sonnet"}])
      config = %{config | auth_status: fn _cfg, _env -> :signed_out end}

      assert {{:unavailable, :not_signed_in, remedy}, []} = Route.discover(config, nil)
      assert remedy =~ "claude auth login"
      assert Route.models(status: config.status) == []
      refute_received {:scripted_started, _ref, _session, _opts}
    end

    test "explicit no-subscription auth status hides models and avoids suggesting sign-in", %{
      config: config
    } do
      Status.put_models(config.status, [%{"value" => "sonnet", "displayName" => "Sonnet"}])
      config = %{config | auth_status: fn _cfg, _env -> {:no_subscription, :explicit} end}

      assert {{:unavailable, :no_subscription, remedy}, []} = Route.discover(config, nil)
      refute remedy =~ "claude auth login"
      assert Route.models(status: config.status) == []
      refute_received {:scripted_started, _ref, _session, _opts}
    end

    test "initialize signed-out response does not store advertised models or return fallbacks", %{
      config: config
    } do
      task = Task.async(fn -> Route.discover(config, nil) end)
      cc = started_without_init()

      push(cc, %{
        "type" => "control_response",
        "response" => %{
          "subtype" => "success",
          "request_id" => "minga_init",
          "response" => %{
            "account" => %{"tokenSource" => "none", "apiProvider" => "firstParty"},
            "models" => [%{"value" => "sonnet", "displayName" => "Sonnet"}],
            "claude_code_version" => "2.1.330"
          }
        }
      })

      assert {{:unavailable, :not_signed_in, _remedy}, []} = Task.await(task)
      assert Route.models(status: config.status) == []
    end

    test "initialize with no subscription signal stays available as inconclusive and hides account data",
         %{config: config} do
      task = Task.async(fn -> Route.discover(config, nil) end)
      cc = started_without_init()

      push(cc, %{
        "type" => "control_response",
        "response" => %{
          "subtype" => "success",
          "request_id" => "minga_init",
          "response" => %{
            "account" => %{"email" => "private@example.test", "apiProvider" => "firstParty"},
            "models" => [%{"value" => "sonnet", "displayName" => "Sonnet"}],
            "claude_code_version" => "2.1.330"
          }
        }
      })

      assert {{:ready, "Claude Code (check inconclusive)"}, [%{id: "sonnet"}]} = Task.await(task)
      refute Enum.any?(Route.models(status: config.status), &(&1.id =~ "private"))
    end

    test "transient failure keeps models instead of treating failure as revocation", %{
      config: config
    } do
      Status.put_models(config.status, [%{"value" => "sonnet", "displayName" => "Sonnet"}])
      config = %{config | auth_status: fn _cfg, _env -> {:error, :timeout} end}

      task = Task.async(fn -> Route.discover(config, nil) end)
      cc = started_without_init()
      Scripted.exit(cc.session, cc.ref, 1)

      assert {{:unavailable, :claude_failed, _remedy}, :keep_models} = Task.await(task)
      assert [%{id: "sonnet"}] = Route.models(status: config.status)
    end

    test "active plan limit keeps models and reset context distinct from revocation", %{
      config: config
    } do
      Status.put_models(config.status, [%{"value" => "sonnet", "displayName" => "Sonnet"}])
      resets_at = System.os_time(:second) + 3_600

      Status.rate_limit(config.status, %MingaClaudeBridge.Wire.RateLimit{
        status: :rejected,
        resets_at: resets_at
      })

      assert {{:unavailable, :rate_limited, remedy}, :keep_models} = Route.discover(config, nil)
      assert remedy =~ "resets at"
      assert [%{id: "sonnet"}] = Route.models(status: config.status)
    end

    test "ready initialize with empty models keeps fallback models instead of hiding them", %{
      config: config
    } do
      task = Task.async(fn -> Route.discover(config, nil) end)
      cc = started_without_init()

      push(cc, %{
        "type" => "control_response",
        "response" => %{
          "subtype" => "success",
          "request_id" => "minga_init",
          "response" => %{
            "account" => %{"subscriptionType" => "Claude Pro"},
            "models" => [],
            "claude_code_version" => "2.1.330"
          }
        }
      })

      assert {{:ready, "Claude Pro"}, models} = Task.await(task)
      assert models == Mapping.fallback_models()
      assert Route.models(status: config.status) == Mapping.fallback_models()
    end

    test "recovery after confirmed no-subscription restores models without waiting for TTL", %{
      config: config
    } do
      config = %{config | availability_ttl: 60_000}

      denied = %{config | auth_status: fn _cfg, _env -> {:no_subscription, :explicit} end}
      assert {{:unavailable, :no_subscription, _}, []} = Route.discover(denied, nil)
      assert Route.models(status: config.status) == []

      restored = %{config | auth_status: fn _cfg, _env -> {:signed_in, "Claude Pro"} end}
      task = Task.async(fn -> Route.discover(restored, nil) end)
      cc = started_without_init()

      push(cc, %{
        "type" => "control_response",
        "response" => %{
          "subtype" => "success",
          "request_id" => "minga_init",
          "response" => %{
            "account" => %{"subscriptionType" => "Claude Pro"},
            "models" => [%{"value" => "opus", "displayName" => "Opus"}],
            "claude_code_version" => "2.1.330"
          }
        }
      })

      assert {{:ready, "Claude Pro"}, [%{id: "opus"}]} = Task.await(task)
      assert [%{id: "opus"}] = Route.models(status: config.status)
    end

    test "successful initialize with missing or empty account stays inconclusive and keeps models",
         %{config: config} do
      for missing <- [nil, %{}] do
        signed_in = %{config | auth_status: fn _cfg, _env -> {:signed_in, nil} end}
        task = Task.async(fn -> Route.discover(signed_in, nil) end)
        cc = started_without_init()

        response =
          case missing do
            nil ->
              %{"models" => [%{"value" => "sonnet", "displayName" => "Sonnet"}]}

            map ->
              %{"account" => map, "models" => [%{"value" => "sonnet", "displayName" => "Sonnet"}]}
          end

        push(cc, %{
          "type" => "control_response",
          "response" => %{
            "subtype" => "success",
            "request_id" => "minga_init",
            "response" => Map.put(response, "claude_code_version", "2.1.330")
          }
        })

        assert {{:ready, "Claude Code (check inconclusive)"}, [%{id: "sonnet"}]} =
                 Task.await(task)

        assert [%{id: "sonnet"}] = Route.models(status: config.status)
      end
    end

    test "successful initialize with explicit tokenSource none still reports not_signed_in", %{
      config: config
    } do
      signed_in = %{config | auth_status: fn _cfg, _env -> {:signed_in, "Claude Pro"} end}
      task = Task.async(fn -> Route.discover(signed_in, nil) end)
      cc = started_without_init()

      push(cc, %{
        "type" => "control_response",
        "response" => %{
          "subtype" => "success",
          "request_id" => "minga_init",
          "response" => %{
            "account" => %{"tokenSource" => "none"},
            "models" => [%{"value" => "sonnet", "displayName" => "Sonnet"}],
            "claude_code_version" => "2.1.330"
          }
        }
      })

      assert {{:unavailable, :not_signed_in, _}, []} = Task.await(task)
      assert Route.models(status: config.status) == []
    end
  end

  describe "billing_error classification during turns" do
    test "explicit no-subscription billing_error marks route unavailable and hides models", %{
      config: config
    } do
      Status.put_models(config.status, [%{"value" => "sonnet", "displayName" => "Sonnet"}])
      response = Route.stream(request([user("hello")]), config)
      cc = started()
      _prompt = written(cc)

      push(cc, [
        system_init(),
        %{
          "type" => "assistant",
          "error" => "billing_error",
          "message" => %{"model" => "<synthetic>", "content" => []}
        },
        %{
          "type" => "result",
          "subtype" => "success",
          "is_error" => true,
          "result" => "No active Claude subscription found."
        }
      ])

      assert [{:finish, {:error, :no_subscription}}] = events!(response)
      assert_receive {:reported, :reporter, {:unavailable, :no_subscription, remedy}}
      refute remedy =~ "claude auth login"
      assert Route.models(status: config.status) == []
    end

    test "generic billing_error does not revoke subscription or hide models", %{config: config} do
      Status.put_models(config.status, [%{"value" => "sonnet", "displayName" => "Sonnet"}])
      response = Route.stream(request([user("hello")]), config)
      cc = started()
      _prompt = written(cc)

      push(cc, [
        system_init(),
        %{
          "type" => "assistant",
          "error" => "billing_error",
          "message" => %{"model" => "<synthetic>", "content" => []}
        },
        %{
          "type" => "result",
          "subtype" => "success",
          "is_error" => true,
          "result" => "Payment processing error."
        }
      ])

      assert [{:finish, {:error, {:claude_error, :success, "Payment processing error."}}}] =
               events!(response)

      refute_received {:reported, :reporter, {:unavailable, :no_subscription, _remedy}}
      assert [%{id: "sonnet"}] = Route.models(status: config.status)
    end

    test "payment-method and extra-usage billing_error messages keep models", %{config: config} do
      for message <- [
            "Your account requires an active payment method to renew your subscription.",
            "Not entitled to extra usage credits."
          ] do
        Status.put_models(config.status, [%{"value" => "sonnet", "displayName" => "Sonnet"}])
        response = Route.stream(request([user("hello")]), config)
        cc = started()
        _prompt = written(cc)

        push(cc, [
          system_init(),
          %{
            "type" => "assistant",
            "error" => "billing_error",
            "message" => %{"model" => "<synthetic>", "content" => []}
          },
          %{
            "type" => "result",
            "subtype" => "success",
            "is_error" => true,
            "result" => message
          }
        ])

        assert [{:finish, {:error, {:claude_error, :success, ^message}}}] = events!(response)
        refute_received {:reported, :reporter, {:unavailable, :no_subscription, _remedy}}
        assert [%{id: "sonnet"}] = Route.models(status: config.status)
      end
    end
  end

  defp started_without_init do
    assert_receive {:scripted_started, ref, session, opts}
    assert_receive {:scripted_line, ^ref, initialize}
    assert %{"request" => %{"subtype" => "initialize"}} = JSON.decode!(initialize)
    %{ref: ref, session: session, opts: opts}
  end

  describe "models/1" do
    test "lists the aliases without starting Claude Code before any probe", %{config: config} do
      models = Route.models(transport: {Scripted, controller: self()}, status: config.status)

      assert Enum.map(models, & &1.id) == ["opus", "sonnet", "haiku"]
      assert Enum.all?(models, &(&1.cost == :subscription and &1.tools?))
      refute_received {:scripted_started, _ref, _session, _opts}
    end

    test "lists the models of the last probe", %{config: config} do
      Status.put_models(config.status, [%{"value" => "haiku", "displayName" => "Haiku 5.5"}])
      assert [%{id: "haiku", display_name: "Haiku 5.5"}] = Route.models(status: config.status)
    end
  end
end
