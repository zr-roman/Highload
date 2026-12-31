# Not built: the one place that names the version of Trivy. Backend CI, Frontend CI and the weekly scan of the released
# images read it from here, and Dependabot, which knows how to update a FROM line, offers new versions.
# Not under .github: there GitHub refuses the pull requests Dependabot opens for images, and with them the whole group.
# The digest is what is pulled, the tag is for the reader: a tag moved to another image, as in March 2026, changes nothing.
FROM aquasec/trivy:0.77.0@sha256:6c905f47039ccead7e05e9c452b9a880e02d5a410d7eb6b70fa71fd9f7f54a36
