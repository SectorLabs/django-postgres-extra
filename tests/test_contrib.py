import psqlextra.contrib


def test_contrib_all_names_are_importable():
    for name in psqlextra.contrib.__all__:
        assert hasattr(psqlextra.contrib, name), name
