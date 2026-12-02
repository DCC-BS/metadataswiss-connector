"""Hooks used by tests/test_hooks.py."""


def set_version(model, ctx):
    # Reads a property the built-in transform knows nothing about.
    model.version = ctx.property("release_nummer") or "from-hook"
    return model


def copy_with_title(model, ctx):
    title = model.title.model_copy(update={"de": f"[{ctx.kind}] {model.title.de}"})
    return model.model_copy(update={"title": title})


def drop_internal(model, ctx):
    if ctx.property("stufe") == "intern":
        return None
    return model


def explode(model, ctx):
    raise RuntimeError("kaputt")


def break_model(model, ctx):
    # Assignment is not validated by pydantic; the hook result must be.
    model.title = "not a multi-language model"
    return model


def wrong_type(model, ctx):
    return {"title": "a dict"}


def read_target(model, ctx):
    issued = ctx.read("issued")
    model.version = issued.date().isoformat() if issued else "none"
    return model


not_callable = 42
