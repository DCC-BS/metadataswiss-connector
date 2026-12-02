"""Example instance hook. Copy, rename and adapt; delete what you do not need.

Activate it in profile.toml (the compose file mounts ./hooks read-only at
/opt/connector/hooks):

    [dataspot.hooks]
    paths = ["/opt/connector/hooks"]
    dataset = "example:adjust_dataset"

A hook runs after the built-in transform, on the finished I14Y model of one
record. Return the model to publish it, or None to leave the record out (a
record left out is removed from I14Y if it was published before). Keep it
deterministic: anything that changes between runs (the current time, a
random value, an unordered set) re-publishes the record on every run.

`ctx.property(name, format="text", many=False)` reads any custom property
of the record (formats: text, code, url, url_last_segment, date, boolean,
mandatory). `ctx.read(target)` returns a value exactly as the built-in
transform reads it (targets: see "Configurable sources" in docs/mappings.md).
Changes are validated again; an error makes only this record invalid and is
reported with stage "hook".
"""


def adjust_dataset(model, ctx):
    # Leave out datasets that are marked internal in a property of their own.
    if ctx.property("internal", format="boolean") is True:
        return None

    # Restrict access for datasets flagged as such.
    if ctx.property("access_level", format="code") == "restricted":
        model.access_rights = model.access_rights.model_copy(update={"code": "RESTRICTED"})

    return model
