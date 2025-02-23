"""Reusable chart components for the dashboard."""

import plotly.express as px
import plotly.graph_objects as go
import pandas as pd
from typing import Optional
import streamlit as st

from config import COLORS, RATING_COLORS


def rating_distribution_chart(df: pd.DataFrame, rating_col: str = "listed_stars") -> go.Figure:
    """Create a rating distribution bar chart."""
    rating_counts = df[rating_col].value_counts().sort_index()

    colors = [RATING_COLORS.get(int(r), COLORS["primary"]) for r in rating_counts.index]

    fig = go.Figure(data=[
        go.Bar(
            x=rating_counts.index,
            y=rating_counts.values,
            marker_color=colors,
            text=rating_counts.values,
            textposition="auto"
        )
    ])

    fig.update_layout(
        title="Rating Distribution",
        xaxis_title="Rating",
        yaxis_title="Count",
        showlegend=False
    )

    return fig


def time_series_chart(
    df: pd.DataFrame,
    date_col: str,
    value_col: str,
    title: str = "Time Series",
    color: str = None
) -> go.Figure:
    """Create a time series line chart."""
    fig = px.line(df, x=date_col, y=value_col)

    if color:
        fig.update_traces(line_color=color)

    fig.update_layout(
        title=title,
        xaxis_title="Date",
        yaxis_title=value_col.replace("_", " ").title()
    )

    return fig


def pie_chart(
    values: list,
    names: list,
    title: str = "",
    color_map: Optional[dict] = None
) -> go.Figure:
    """Create a pie chart."""
    fig = px.pie(
        values=values,
        names=names,
        color=names,
        color_discrete_map=color_map
    )

    fig.update_layout(title=title)

    return fig


def scatter_chart(
    df: pd.DataFrame,
    x_col: str,
    y_col: str,
    color_col: Optional[str] = None,
    size_col: Optional[str] = None,
    hover_name: Optional[str] = None,
    title: str = ""
) -> go.Figure:
    """Create a scatter plot."""
    fig = px.scatter(
        df,
        x=x_col,
        y=y_col,
        color=color_col,
        size=size_col,
        hover_name=hover_name,
        opacity=0.7
    )

    fig.update_layout(
        title=title,
        xaxis_title=x_col.replace("_", " ").title(),
        yaxis_title=y_col.replace("_", " ").title()
    )

    return fig


def horizontal_bar_chart(
    df: pd.DataFrame,
    x_col: str,
    y_col: str,
    color_col: Optional[str] = None,
    title: str = ""
) -> go.Figure:
    """Create a horizontal bar chart."""
    fig = px.bar(
        df,
        x=x_col,
        y=y_col,
        orientation="h",
        color=color_col,
        color_continuous_scale="RdYlGn" if color_col else None
    )

    fig.update_layout(
        title=title,
        yaxis={"categoryorder": "total ascending"}
    )

    return fig


def metric_card(label: str, value: str, delta: Optional[str] = None) -> None:
    """Display a metric card."""
    st.metric(label=label, value=value, delta=delta)


def kpi_row(metrics: list) -> None:
    """Display a row of KPI metrics."""
    cols = st.columns(len(metrics))
    for col, metric in zip(cols, metrics):
        with col:
            st.metric(
                label=metric.get("label", ""),
                value=metric.get("value", ""),
                delta=metric.get("delta")
            )
