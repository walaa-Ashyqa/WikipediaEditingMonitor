
import streamlit as st
import pandas as pd
import plotly.express as px
from pymongo import MongoClient
from datetime import datetime, timezone

# =====================================================
# PAGE CONFIGURATION
# =====================================================

st.set_page_config(
    page_title="Wikipedia Editing Monitor",
    page_icon="📊",
    layout="wide"
)

st.title("📊 Wikipedia Editing Monitor")

st.markdown(
    "### Real-Time Streaming Analytics Using HyperLogLog"
)

st.caption(
    "English Wikipedia | Kafka → Spark Streaming → HLL → MongoDB"
)

# =====================================================
# MONGODB CONNECTION
# =====================================================

@st.cache_resource
def get_collection():

    client = MongoClient(
        "mongodb://127.0.0.1:27017",
        serverSelectionTimeoutMS=3000
    )

    client.admin.command("ping")

    return client["WikipediaMonitor"]["minute_statistics"]

# =====================================================
# LOAD DATA
# =====================================================

def load_data():

    collection = get_collection()

    documents = list(
        collection.find(
            {},
            {"_id": 0}
        ).sort("windowStart", 1)
    )

    if not documents:
        return pd.DataFrame()

    df = pd.DataFrame(documents)

    df["windowStart"] = pd.to_datetime(
        df["windowStart"], utc=True
    )

    df["windowEnd"] = pd.to_datetime(
        df["windowEnd"], utc=True
    )

    # Identify new analytics records BEFORE filling missing values.
    if "exactUniqueEditors" in df.columns:
        df["_has_new_analytics"] = (
            df["exactUniqueEditors"].notna()
        )
    else:
        df["_has_new_analytics"] = False

    # Support older MongoDB records.
    numeric_columns = [
        "totalEdits",
        "exactUniqueEditors",
        "uniqueEditorsEstimate",
        "absoluteError",
        "relativeError",
        "botEdits",
        "humanEdits",
        "unknownBotEdits",
        "precision",
        "registerCount",
        "hllMemoryBytes"
    ]

    for column in numeric_columns:

        if column not in df.columns:
            df[column] = 0

        df[column] = pd.to_numeric(
            df[column],
            errors="coerce"
        ).fillna(0)

    return df

# =====================================================
# DASHBOARD
# =====================================================

@st.fragment(run_every="10s")
def show_dashboard():

    try:

        df = load_data()

        if df.empty:

            st.warning(
                "No data available. Waiting for Spark Streaming..."
            )

            return

        # Only records containing the new analytics fields.
        new_df = df[
            df["_has_new_analytics"]
        ].copy()

        # =================================================
        # GENERAL METRICS
        # =================================================

        total_edits = int(df["totalEdits"].sum())

        stored_windows = len(df)

        total_estimates = int(
            df["uniqueEditorsEstimate"].sum()
        )

        valid_precision = df.loc[
            df["precision"] > 0, "precision"
        ]

        precision = (
            int(valid_precision.iloc[-1])
            if not valid_precision.empty else 12
        )

        valid_registers = df.loc[
            df["registerCount"] > 0, "registerCount"
        ]

        register_count = (
            int(valid_registers.iloc[-1])
            if not valid_registers.empty else 2 ** precision
        )

        valid_memory = df.loc[
            df["hllMemoryBytes"] > 0, "hllMemoryBytes"
        ]

        hll_memory = (
            int(valid_memory.iloc[-1])
            if not valid_memory.empty else register_count
        )

        # =================================================
        # MAIN KPI METRICS
        # =================================================

        st.subheader("Overview")

        col1, col2, col3, col4 = st.columns(4)

        col1.metric(
            "Total Edits",
            f"{total_edits:,}"
        )

        col2.metric(
            "Stored Windows",
            f"{stored_windows:,}"
        )

        col3.metric(
            "Sum of Window Estimates",
            f"{total_estimates:,}"
        )

        col4.metric(
            "HLL Precision",
            f"p = {precision}"
        )

        st.divider()

        # =================================================
        # 1. EDITING ACTIVITY
        # =================================================

        st.subheader("1. Editing Activity Over Time")

        fig_edits = px.line(
            df,
            x="windowStart",
            y="totalEdits",
            markers=True,
            title="Total Edits per Minute",
            labels={
                "windowStart": "Time (UTC)",
                "totalEdits": "Number of Edits"
            }
        )

        st.plotly_chart(
            fig_edits,
            use_container_width=True
        )

        # =================================================
        # 2. ESTIMATED UNIQUE EDITORS
        # =================================================

        st.subheader("2. Estimated Unique Editors")

        estimated_df = df[
            df["uniqueEditorsEstimate"] > 0
        ].copy()

        if not estimated_df.empty:

            fig_estimated = px.line(
                estimated_df,
                x="windowStart",
                y="uniqueEditorsEstimate",
                markers=True,
                title="Estimated Unique Editors Over Time",
                labels={
                    "windowStart": "Time",
                    "uniqueEditorsEstimate": "Estimated Unique Editors"
                }
            )

            fig_estimated.update_layout(
                xaxis_title="Time",
                yaxis_title="Estimated Unique Editors",
                hovermode="x unified"
            )

            st.plotly_chart(
                fig_estimated,
                use_container_width=True
            )

        else:

            st.info(
                "No estimated unique editor data available yet."
            )

        # =================================================
        # 3. EDITS VS UNIQUE EDITORS
        # =================================================

        st.subheader("3. Edits vs Unique Editors")

        comparison_df = df[
            (df["totalEdits"] > 0) |
            (df["uniqueEditorsEstimate"] > 0)
        ].copy()

        if not comparison_df.empty:

            fig_comparison = px.bar(
                comparison_df,
                x="windowStart",
                y=[
                    "totalEdits",
                    "uniqueEditorsEstimate"
                ],
                barmode="group",
                title="Edits vs Estimated Unique Editors",
                labels={
                    "windowStart": "Time",
                    "value": "Count",
                    "variable": "Metric"
                }
            )

            fig_comparison.update_layout(
                xaxis_title="Time",
                yaxis_title="Count",
                hovermode="x unified",
                legend_title="Metric"
            )

            st.plotly_chart(
                fig_comparison,
                use_container_width=True
            )

        else:

            st.info(
                "No comparison data available yet."
            )

        # =================================================
        # 4. EXACT COUNTING VS HYPERLOGLOG
        # =================================================

        st.divider()

        st.subheader(
            "4. Exact Counting vs HyperLogLog"
        )

        if not new_df.empty:

            exact_total = int(
                new_df["exactUniqueEditors"].sum()
            )

            hll_total = int(
                new_df["uniqueEditorsEstimate"].sum()
            )

            avg_error = float(
                new_df["relativeError"].mean()
            )

            col1, col2, col3 = st.columns(3)

            col1.metric(
                "Sum of Exact Window Counts",
                f"{exact_total:,}"
            )

            col2.metric(
                "Sum of HLL Window Estimates",
                f"{hll_total:,}"
            )

            col3.metric(
                "Average Relative Error",
                f"{avg_error:.3f}%"
            )

            comparison = new_df[
                [
                    "windowStart",
                    "exactUniqueEditors",
                    "uniqueEditorsEstimate"
                ]
            ].melt(
                id_vars="windowStart",
                var_name="Method",
                value_name="Unique Editors"
            )

            comparison["Method"] = comparison["Method"].replace({
                "exactUniqueEditors": "Exact Counting",
                "uniqueEditorsEstimate": "HyperLogLog"
            })

            fig_exact_hll = px.line(
                comparison,
                x="windowStart",
                y="Unique Editors",
                color="Method",
                markers=True,
                title="Exact vs HLL Unique Editors per Minute"
            )

            st.plotly_chart(
                fig_exact_hll,
                use_container_width=True
            )

            # Relative Error Chart

            fig_error = px.line(
                new_df,
                x="windowStart",
                y="relativeError",
                markers=True,
                title="HyperLogLog Relative Error Over Time",
                labels={
                    "windowStart": "Time (UTC)",
                    "relativeError": "Relative Error (%)"
                }
            )

            fig_error.add_hline(
                y=1.625,
                line_dash="dash",
                annotation_text="Theoretical RSE: 1.625%"
            )

            st.plotly_chart(
                fig_error,
                use_container_width=True
            )

            st.caption(
                "The theoretical RSE for p=12 is approximately "
                "1.625%. Individual observed errors can be higher "
                "or lower."
            )

        else:

            st.info(
                "Waiting for new Exact vs HLL records from Spark."
            )

        # =================================================
        # 5. BOT VS HUMAN ACTIVITY
        # =================================================

        st.divider()

        st.subheader("5. Bot vs Human Activity")

        if not new_df.empty:

            bot_total = int(
                new_df["botEdits"].sum()
            )

            human_total = int(
                new_df["humanEdits"].sum()
            )

            unknown_total = int(
                new_df["unknownBotEdits"].sum()
            )

            classified_total = bot_total + human_total

            all_classified = (
                bot_total + human_total + unknown_total
            )

            bot_percentage = (
                bot_total / classified_total * 100
                if classified_total > 0 else 0
            )

            human_percentage = (
                human_total / classified_total * 100
                if classified_total > 0 else 0
            )

            col1, col2, col3 = st.columns(3)

            col1.metric(
                "Bot Edits",
                f"{bot_total:,}",
                f"{bot_percentage:.1f}% of classified edits"
            )

            col2.metric(
                "Human Edits",
                f"{human_total:,}",
                f"{human_percentage:.1f}% of classified edits"
            )

            col3.metric(
                "Unknown",
                f"{unknown_total:,}"
            )

            # Stacked activity chart

            bot_human_data = new_df[
                [
                    "windowStart",
                    "botEdits",
                    "humanEdits",
                    "unknownBotEdits"
                ]
            ].melt(
                id_vars="windowStart",
                var_name="Category",
                value_name="Edits"
            )

            bot_human_data["Category"] = (
                bot_human_data["Category"].replace({
                    "botEdits": "Bots",
                    "humanEdits": "Humans",
                    "unknownBotEdits": "Unknown"
                })
            )

            fig_bot_human = px.bar(
                bot_human_data,
                x="windowStart",
                y="Edits",
                color="Category",
                barmode="stack",
                title="Bot vs Human Edits per Minute",
                labels={
                    "windowStart": "Time (UTC)",
                    "Edits": "Number of Edits"
                }
            )

            st.plotly_chart(
                fig_bot_human,
                use_container_width=True
            )

            # Overall activity distribution

            if all_classified > 0:

                activity_distribution = pd.DataFrame({
                    "Category": [
                        "Bots",
                        "Humans",
                        "Unknown"
                    ],
                    "Edits": [
                        bot_total,
                        human_total,
                        unknown_total
                    ]
                })

                fig_distribution = px.pie(
                    activity_distribution,
                    names="Category",
                    values="Edits",
                    hole=0.45,
                    title="Overall Editing Activity Distribution"
                )

                st.plotly_chart(
                    fig_distribution,
                    use_container_width=True
                )

            st.caption(
                "Bot and human percentages use classified edits "
                "only. Unknown events are reported separately."
            )

        else:

            st.info(
                "Waiting for new Bot vs Human records from Spark."
            )

        # =================================================
        # 6. HLL CONFIGURATION
        # =================================================

        st.divider()

        st.subheader(
            "6. HyperLogLog Configuration"
        )

        c1, c2, c3 = st.columns(3)

        c1.metric(
            "Precision",
            precision
        )

        c2.metric(
            "Registers",
            f"{register_count:,}"
        )

        c3.metric(
            "Register Memory",
            f"{hll_memory:,} Bytes"
        )

        st.caption(
            "Register memory represents the HLL sketch registers, "
            "not the total Spark state memory."
        )

        # =================================================
        # 7. STREAMING RECORDS
        # =================================================

        st.divider()

        st.subheader(
            "7. Streaming Window Records"
        )

        display_columns = [
            "windowStart",
            "totalEdits",
            "exactUniqueEditors",
            "uniqueEditorsEstimate",
            "relativeError",
            "botEdits",
            "humanEdits",
            "unknownBotEdits"
        ]

        st.dataframe(
            df.sort_values(
                "windowStart",
                ascending=False
            )[display_columns],
            use_container_width=True,
            hide_index=True
        )

        # =================================================
        # LAST REFRESH
        # =================================================

        st.caption(
            "Last refresh: "
            + datetime.now(timezone.utc).strftime(
                "%Y-%m-%d %H:%M:%S UTC"
            )
        )

    except Exception as error:

        st.error(
            f"Dashboard Error: {error}"
        )

# =====================================================
# RUN DASHBOARD
# =====================================================

show_dashboard()