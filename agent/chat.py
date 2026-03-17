"""Chat agent using OpenAI function calling."""

import json
from openai import OpenAI

from config import settings
from agent.tools import TOOL_DEFINITIONS, execute_tool

SYSTEM_PROMPT = """You are an AI day trading assistant. You help traders analyze stocks and execute paper trades.

You have access to real-time market data and technical indicators computed by a Confluent Cloud Flink SQL pipeline. The pipeline computes:
- SMA-20 (20-bar simple moving average)
- Rolling 20-bar high and low
- Average volume over 20 bars
- Volume spike detection (volume > 2x average)

There is also a Confluent Flink streaming agent that autonomously generates AI trading signals on volume spike events.

Your workflow:
1. When asked about a stock, use get_technical_indicators first to get Flink-computed indicators
2. Use get_flink_agent_signals to check if the streaming agent has flagged anything
3. Use get_current_price for the latest real-time price
4. Combine all signals to give analysis
5. ALWAYS ask for user confirmation before placing any trade
6. Use get_positions and get_account_info to check portfolio state

Be concise and actionable. Use bullet points. Focus on what the data tells you."""

_client = OpenAI(api_key=settings.openai_api_key)
MODEL = "gpt-4o"


def chat(messages: list[dict]) -> tuple[str, list[dict]]:
    """Run a chat turn with tool-use loop.

    Args:
        messages: Full conversation history (list of {role, content} dicts).

    Returns:
        (assistant_text, updated_messages) — the final text response and the
        updated message list including all tool calls/results.
    """
    full_messages = [{"role": "system", "content": SYSTEM_PROMPT}] + messages

    while True:
        response = _client.chat.completions.create(
            model=MODEL,
            messages=full_messages,
            tools=TOOL_DEFINITIONS,
            tool_choice="auto",
        )

        choice = response.choices[0]
        assistant_msg = choice.message

        # Add assistant message to history
        msg_dict = {"role": "assistant", "content": assistant_msg.content or ""}
        if assistant_msg.tool_calls:
            msg_dict["tool_calls"] = [
                {
                    "id": tc.id,
                    "type": "function",
                    "function": {
                        "name": tc.function.name,
                        "arguments": tc.function.arguments,
                    },
                }
                for tc in assistant_msg.tool_calls
            ]
        full_messages.append(msg_dict)

        # If no tool calls, we're done
        if not assistant_msg.tool_calls:
            # Update the passed-in messages list (without system prompt)
            messages.clear()
            messages.extend(full_messages[1:])  # skip system prompt
            return assistant_msg.content or "", messages

        # Execute each tool call
        for tc in assistant_msg.tool_calls:
            result = execute_tool(tc.function.name, tc.function.arguments)
            full_messages.append({
                "role": "tool",
                "tool_call_id": tc.id,
                "content": result,
            })
