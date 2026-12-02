"""A hook loaded by file path (``file_hook.py:mark``) instead of module name."""


def mark(model, ctx):
    model.version = "from-file"
    return model
