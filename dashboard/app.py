"""
Yelp Analytics Dashboard

Main entry point for the Streamlit dashboard.
Run with: streamlit run app.py
"""

import streamlit as st
from config import PAGE_CONFIG
from data_loader import check_data_availability, generate_sample_data

# Page configuration
st.set_page_config(**PAGE_CONFIG)

# Custom CSS
st.markdown("""
<style>
    .main-header {
        font-size: 2.5rem;
        font-weight: 700;
        color: #FF4B4B;
        margin-bottom: 0;
    }
    .sub-header {
        font-size: 1.2rem;
        color: #666;
        margin-top: 0;
    }
    .metric-card {
        background-color: #f8f9fa;
        border-radius: 10px;
        padding: 20px;
        text-align: center;
    }
    .stMetric {
        background-color: #f8f9fa;
        padding: 15px;
        border-radius: 10px;
    }
</style>
""", unsafe_allow_html=True)


def main():
    """Main dashboard application."""
    # Sidebar navigation
    st.sidebar.title("Navigation")

    # Check data availability
    data_status = check_data_availability()
    data_available = any(data_status.values())

    # Demo mode toggle
    use_demo_data = st.sidebar.checkbox(
        "Use Demo Data",
        value=not data_available,
        help="Use sample data for demonstration"
    )

    if not data_available and not use_demo_data:
        st.warning("""
        No data found. Please either:
        1. Run the Spark transformation pipeline to generate data
        2. Enable 'Use Demo Data' in the sidebar for a demonstration
        """)

    # Navigation
    page = st.sidebar.radio(
        "Select Page",
        ["Overview", "Business Analytics", "User Analytics", "Trends", "Categories"]
    )

    # Data status in sidebar
    st.sidebar.markdown("---")
    st.sidebar.markdown("### Data Status")
    for table, available in data_status.items():
        icon = "✅" if available else "❌"
        st.sidebar.text(f"{icon} {table}")

    # Load data
    if use_demo_data:
        st.sidebar.info("Using demo data")
        data = generate_sample_data()
    else:
        data = None  # Will be loaded in individual pages

    # Render selected page
    if page == "Overview":
        render_overview(data, use_demo_data)
    elif page == "Business Analytics":
        render_business_analytics(data, use_demo_data)
    elif page == "User Analytics":
        render_user_analytics(data, use_demo_data)
    elif page == "Trends":
        render_trends(data, use_demo_data)
    elif page == "Categories":
        render_categories(data, use_demo_data)


def render_overview(data, use_demo_data):
    """Render the overview page."""
    st.markdown('<p class="main-header">Yelp Analytics Dashboard</p>', unsafe_allow_html=True)
    st.markdown('<p class="sub-header">Comprehensive analytics for Yelp business data</p>', unsafe_allow_html=True)
    st.markdown("---")

    if data is None and not use_demo_data:
        from data_loader import load_business_metrics, load_user_metrics, load_time_series, load_category_metrics
        business_df = load_business_metrics()
        user_df = load_user_metrics()
        time_df = load_time_series()
        category_df = load_category_metrics()
    else:
        business_df = data.get("business_metrics") if data else None
        user_df = data.get("user_metrics") if data else None
        time_df = data.get("time_series") if data else None
        category_df = data.get("category_metrics") if data else None

    # Key metrics
    col1, col2, col3, col4 = st.columns(4)

    with col1:
        total_businesses = len(business_df) if business_df is not None else 0
        st.metric("Total Businesses", f"{total_businesses:,}")

    with col2:
        total_users = len(user_df) if user_df is not None else 0
        st.metric("Total Users", f"{total_users:,}")

    with col3:
        if time_df is not None:
            total_reviews = time_df["review_count"].sum()
            st.metric("Total Reviews", f"{total_reviews:,}")
        else:
            st.metric("Total Reviews", "N/A")

    with col4:
        if business_df is not None:
            avg_rating = business_df["avg_review_stars"].mean()
            st.metric("Avg Rating", f"{avg_rating:.2f} ⭐")
        else:
            st.metric("Avg Rating", "N/A")

    st.markdown("---")

    # Charts
    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Rating Distribution")
        if business_df is not None:
            import plotly.express as px
            rating_dist = business_df["listed_stars"].value_counts().sort_index()
            fig = px.bar(
                x=rating_dist.index,
                y=rating_dist.values,
                labels={"x": "Rating", "y": "Count"},
                color=rating_dist.values,
                color_continuous_scale="RdYlGn"
            )
            fig.update_layout(showlegend=False, coloraxis_showscale=False)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No data available")

    with col2:
        st.subheader("Business Status")
        if business_df is not None:
            import plotly.express as px
            status_counts = business_df["is_open"].value_counts()
            labels = ["Open" if x else "Closed" for x in status_counts.index]
            fig = px.pie(
                values=status_counts.values,
                names=labels,
                color=labels,
                color_discrete_map={"Open": "#28A745", "Closed": "#DC3545"}
            )
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No data available")

    # Top categories
    st.subheader("Top Categories by Business Count")
    if category_df is not None:
        import plotly.express as px
        top_categories = category_df.nlargest(10, "business_count")
        fig = px.bar(
            top_categories,
            x="business_count",
            y="category",
            orientation="h",
            color="avg_rating",
            color_continuous_scale="RdYlGn"
        )
        fig.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No category data available")


def render_business_analytics(data, use_demo_data):
    """Render business analytics page."""
    st.header("Business Analytics")

    if data is None and not use_demo_data:
        from data_loader import load_business_metrics
        df = load_business_metrics()
    else:
        df = data.get("business_metrics") if data else None

    if df is None:
        st.warning("No business data available")
        return

    # Filters
    col1, col2, col3 = st.columns(3)
    with col1:
        states = ["All"] + sorted(df["state"].dropna().unique().tolist())
        selected_state = st.selectbox("State", states)
    with col2:
        categories = ["All"] + sorted(df["primary_category"].dropna().unique().tolist())
        selected_category = st.selectbox("Category", categories)
    with col3:
        tiers = ["All"] + sorted(df["performance_tier"].dropna().unique().tolist())
        selected_tier = st.selectbox("Performance Tier", tiers)

    # Apply filters
    filtered_df = df.copy()
    if selected_state != "All":
        filtered_df = filtered_df[filtered_df["state"] == selected_state]
    if selected_category != "All":
        filtered_df = filtered_df[filtered_df["primary_category"] == selected_category]
    if selected_tier != "All":
        filtered_df = filtered_df[filtered_df["performance_tier"] == selected_tier]

    st.markdown(f"Showing **{len(filtered_df):,}** businesses")

    # Metrics
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("Avg Rating", f"{filtered_df['avg_review_stars'].mean():.2f}")
    with col2:
        st.metric("Avg Reviews", f"{filtered_df['total_reviews'].mean():.0f}")
    with col3:
        open_pct = (filtered_df["is_open"].sum() / len(filtered_df) * 100)
        st.metric("Open Rate", f"{open_pct:.1f}%")
    with col4:
        st.metric("Avg Engagement", f"{filtered_df['engagement_score'].mean():.0f}")

    # Charts
    import plotly.express as px

    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Rating vs Review Count")
        sample_df = filtered_df.sample(min(500, len(filtered_df)))
        fig = px.scatter(
            sample_df,
            x="total_reviews",
            y="avg_review_stars",
            color="is_open",
            hover_name="name",
            opacity=0.6
        )
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Performance Tier Distribution")
        tier_counts = filtered_df["performance_tier"].value_counts()
        fig = px.bar(x=tier_counts.index, y=tier_counts.values)
        st.plotly_chart(fig, use_container_width=True)

    # Top businesses table
    st.subheader("Top Performing Businesses")
    top_businesses = filtered_df.nlargest(20, "avg_review_stars")[
        ["name", "city", "state", "primary_category", "avg_review_stars", "total_reviews", "performance_tier"]
    ]
    st.dataframe(top_businesses, use_container_width=True)


def render_user_analytics(data, use_demo_data):
    """Render user analytics page."""
    st.header("User Analytics")

    if data is None and not use_demo_data:
        from data_loader import load_user_metrics
        df = load_user_metrics()
    else:
        df = data.get("user_metrics") if data else None

    if df is None:
        st.warning("No user data available")
        return

    # Metrics
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("Total Users", f"{len(df):,}")
    with col2:
        avg_reviews = df["actual_review_count"].mean()
        st.metric("Avg Reviews/User", f"{avg_reviews:.1f}")
    with col3:
        elite_pct = (df["is_elite"].sum() / len(df) * 100)
        st.metric("Elite Users", f"{elite_pct:.1f}%")
    with col4:
        avg_rating = df["avg_rating_given"].mean()
        st.metric("Avg Rating Given", f"{avg_rating:.2f}")

    import plotly.express as px

    # Charts
    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Reviewer Type Distribution")
        type_counts = df["reviewer_type"].value_counts()
        fig = px.pie(values=type_counts.values, names=type_counts.index)
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Reviews per User Distribution")
        fig = px.histogram(df, x="actual_review_count", nbins=50)
        fig.update_xaxes(range=[0, 100])
        st.plotly_chart(fig, use_container_width=True)

    # Top influencers
    st.subheader("Top Influencers")
    top_users = df.nlargest(20, "influence_score")[
        ["name", "actual_review_count", "avg_rating_given", "influence_score", "reviewer_type", "is_elite"]
    ]
    st.dataframe(top_users, use_container_width=True)


def render_trends(data, use_demo_data):
    """Render trends page."""
    st.header("Trends Over Time")

    if data is None and not use_demo_data:
        from data_loader import load_time_series
        df = load_time_series()
    else:
        df = data.get("time_series") if data else None

    if df is None:
        st.warning("No time series data available")
        return

    # Ensure date column is datetime
    df["review_date"] = pd.to_datetime(df["review_date"])

    import plotly.express as px
    import plotly.graph_objects as go

    # Date range filter
    col1, col2 = st.columns(2)
    with col1:
        start_date = st.date_input("Start Date", df["review_date"].min())
    with col2:
        end_date = st.date_input("End Date", df["review_date"].max())

    filtered_df = df[(df["review_date"] >= pd.Timestamp(start_date)) &
                     (df["review_date"] <= pd.Timestamp(end_date))]

    # Review volume over time
    st.subheader("Daily Review Volume")
    fig = px.line(filtered_df, x="review_date", y="review_count")
    fig.update_traces(line_color="#FF4B4B")
    st.plotly_chart(fig, use_container_width=True)

    # Rating trend
    st.subheader("Average Rating Over Time")
    fig = px.line(filtered_df, x="review_date", y="avg_rating")
    fig.update_traces(line_color="#1F77B4")
    fig.update_yaxes(range=[3, 5])
    st.plotly_chart(fig, use_container_width=True)

    # Monthly aggregation
    st.subheader("Monthly Summary")
    monthly_df = filtered_df.groupby(["review_year", "review_month"]).agg({
        "review_count": "sum",
        "avg_rating": "mean",
        "unique_reviewers": "sum"
    }).reset_index()
    monthly_df["month"] = pd.to_datetime(
        monthly_df["review_year"].astype(str) + "-" + monthly_df["review_month"].astype(str) + "-01"
    )

    fig = go.Figure()
    fig.add_trace(go.Bar(x=monthly_df["month"], y=monthly_df["review_count"], name="Reviews"))
    fig.add_trace(go.Scatter(x=monthly_df["month"], y=monthly_df["avg_rating"] * 10000,
                             name="Avg Rating (scaled)", yaxis="y2"))
    fig.update_layout(yaxis2=dict(overlaying="y", side="right"))
    st.plotly_chart(fig, use_container_width=True)


def render_categories(data, use_demo_data):
    """Render categories page."""
    st.header("Category Analytics")

    if data is None and not use_demo_data:
        from data_loader import load_category_metrics
        df = load_category_metrics()
    else:
        df = data.get("category_metrics") if data else None

    if df is None:
        st.warning("No category data available")
        return

    import plotly.express as px

    # Top categories by size
    st.subheader("Categories by Business Count")
    top_20 = df.nlargest(20, "business_count")
    fig = px.bar(
        top_20,
        x="business_count",
        y="category",
        orientation="h",
        color="avg_rating",
        color_continuous_scale="RdYlGn"
    )
    fig.update_layout(yaxis={"categoryorder": "total ascending"}, height=600)
    st.plotly_chart(fig, use_container_width=True)

    # Rating vs Size scatter
    st.subheader("Category Size vs Rating")
    fig = px.scatter(
        df,
        x="business_count",
        y="avg_rating",
        size="total_reviews",
        color="category_tier",
        hover_name="category",
        log_x=True
    )
    st.plotly_chart(fig, use_container_width=True)

    # Category table
    st.subheader("All Categories")
    display_df = df[["category", "business_count", "avg_rating", "total_reviews", "category_tier"]].copy()
    display_df = display_df.sort_values("business_count", ascending=False)
    st.dataframe(display_df, use_container_width=True)


if __name__ == "__main__":
    import pandas as pd
    main()
