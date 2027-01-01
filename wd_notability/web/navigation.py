"""Shared navigation for the report, help and administration pages."""

_LINKS = (
    ("/", "Home"),
    ("/creations", "Creations dashboard"),
    ("/creations/history", "Creation history"),
    ("/user", "User report"),
    ("/creations/event", "Event report"),
    ("/creations/instructor", "Instructor report"),
    ("/creations/campaign", "Campaign report"),
    ("/creations.md", "Class guide"),
    ("/help.md", "Help"),
)


def site_navigation(current: str = "") -> str:
    links = []
    for path, label in _LINKS:
        active = ' aria-current="page"' if path == current else ""
        links.append(f'<a href="{path}"{active}>{label}</a>')
    return (
        '<link rel="stylesheet" href="/static/navigation.css">'
        '<nav class="site-nav" aria-label="Main">' + " ".join(links) + "</nav>"
    )
