"""Route Streamlit navigation to the lab's three dashboard pages."""

from collections.abc import Callable
from typing import cast

import streamlit as st

from config import TOPIC
from dashboard_pages.activity import render_activity_page
from dashboard_pages.lifecycle_view import render_lifecycle_page
from dashboard_pages.page_explorer import render_page_explorer_page
from dashboard_pages.pipeline_health import render_pipeline_health_page

REFRESH_SECONDS = 10

# Page configuration must be set before the page writes any Streamlit elements.
st.set_page_config(page_title="Wikipedia Kafka Lab", layout="wide")


def refreshed_page(page_renderer: Callable[[], None]) -> Callable[[], None]:
    """Refresh one page's content without rerunning the navigation frame."""
    # Streamlit's fragment decorator is dynamically typed; keep the page's
    # no-argument callable signature clear to static type checkers.
    return cast(
        Callable[[], None],
        st.fragment(run_every=f"{REFRESH_SECONDS}s")(page_renderer),
    )


activity_page = refreshed_page(render_activity_page)
page_explorer_page = refreshed_page(render_page_explorer_page)
pipeline_health_page = refreshed_page(render_pipeline_health_page)
lifecycle_page = refreshed_page(render_lifecycle_page)


pages = [
    st.Page(
        activity_page,
        title="Activity",
        icon=":material/monitoring:",
        default=True,
    ),
    st.Page(page_explorer_page, title="Page explorer", icon=":material/article:"),
    st.Page(
        pipeline_health_page,
        title="Pipeline health",
        icon=":material/health_and_safety:",
    ),
    st.Page(lifecycle_page, title="Lifecycle", icon=":material/history:"),
]
current_page = st.navigation(pages)

# This is outside the page fragments, so the mode stays visible during refreshes.
st.sidebar.caption(f"Mode: `{TOPIC.rsplit('.', maxsplit=1)[-1]}`")
current_page.run()
