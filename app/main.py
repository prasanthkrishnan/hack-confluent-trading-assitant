"""Streamlit chat UI for the AI Trading Assistant."""

import streamlit as st

from agent.chat import chat

st.set_page_config(page_title="AI Trading Assistant", page_icon="📈", layout="wide")
st.title("AI Trading Assistant")
st.caption("Powered by Confluent Cloud (Kafka + Flink SQL + AI) · OpenAI GPT-4o · Alpaca Paper Trading")

# --- Sidebar: account & positions ---
with st.sidebar:
    st.header("Portfolio")

    if st.button("Refresh", key="refresh_sidebar"):
        st.rerun()

    try:
        from agent.tools import get_account_info, get_positions

        account = get_account_info()
        st.metric("Equity", f"${float(account['equity']):,.2f}")
        st.metric("Buying Power", f"${float(account['buying_power']):,.2f}")
        st.metric("Cash", f"${float(account['cash']):,.2f}")

        st.divider()
        st.subheader("Open Positions")
        positions = get_positions()
        if positions["positions"]:
            for p in positions["positions"]:
                pl = float(p["unrealized_pl"])
                color = "green" if pl >= 0 else "red"
                st.markdown(
                    f"**{p['symbol']}** · {p['qty']} shares\n\n"
                    f"Entry: ${float(p['avg_entry']):,.2f} · "
                    f"Now: ${float(p['current_price']):,.2f}\n\n"
                    f"P&L: :{color}[${pl:,.2f}]"
                )
        else:
            st.info("No open positions")
    except Exception as e:
        st.error(f"Could not load portfolio: {e}")

    st.divider()
    st.subheader("Tracked Symbols")
    from config import settings
    for sym in settings.symbol_list:
        st.code(sym, language=None)

# --- Chat interface ---
if "messages" not in st.session_state:
    st.session_state.messages = []

# Display chat history
for msg in st.session_state.messages:
    if msg["role"] in ("user", "assistant"):
        with st.chat_message(msg["role"]):
            st.markdown(msg["content"])

# Chat input
if prompt := st.chat_input("Ask about a stock, get analysis, or place a trade..."):
    # Add user message
    st.session_state.messages.append({"role": "user", "content": prompt})
    with st.chat_message("user"):
        st.markdown(prompt)

    # Get agent response
    with st.chat_message("assistant"):
        with st.spinner("Thinking..."):
            response_text, updated_messages = chat(list(st.session_state.messages))
            st.markdown(response_text)

    # Update messages (includes tool call history for context)
    st.session_state.messages = [
        m for m in updated_messages if m["role"] in ("user", "assistant") and m.get("content")
    ]
