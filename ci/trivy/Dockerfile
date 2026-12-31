# Not built: the one place that names the version of Trivy. Backend CI, Frontend CI and the weekly scan of the released
# images read it from here, and Dependabot, which knows how to update a FROM line, offers new versions.
# Not under .github: there GitHub refuses the pull requests Dependabot opens for images, and with them the whole group.
# The digest is what is pulled, the tag is for the reader: a tag moved to another image, as in March 2026, changes nothing.
FROM aquasec/trivy:0.76.2@sha256:8f6bb947dbc528902e11f2f5be52f7b519f6a39d5d148f41166f2040499768fb
