from types import ModuleType
import sys

import pytest

from apsis.lib.imp import import_fqname


def test_import_fqname_remembers_only_names_it_found(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ImportError):
        import_fqname("made_up_module.Thing")

    module = ModuleType("made_up_module")
    module.Thing = first = object()
    monkeypatch.setitem(sys.modules, "made_up_module", module)
    assert import_fqname("made_up_module.Thing") is first

    module.Thing = object()
    assert import_fqname("made_up_module.Thing") is first
