"""The resolver's three sources and the address parameters, as pure functions.

An asset's list is its type's live rows, then what discovery found, then its
own live rows, merged column by column (``values`` and ``protocol`` key by
key). The ``{name}`` placeholders in ``address`` and in the text values of
``protocol`` are then filled from ``address_params``; a placeholder that
cannot be filled fails the whole asset with a message.
"""

import json

from collector_core import resolver
from collector_core.resolver import DATAPOINT_COLUMNS, DISCOVERED_LIMIT, ResolveError

TYPES = {"P200": {"asset_type_id": "P200", "name": "Packer P200"}}


def type_rows(**rows):
    return {"P200": {dp: {"asset_type_id": "P200", "datapoint_id": dp, **row}
                     for dp, row in rows.items()}}


def own(**rows):
    return {dp: {"asset_id": "a1", "datapoint_id": dp, **row} for dp, row in rows.items()}


def packer(**extra):
    return {"asset_id": "a1", "asset_type_id": "P200", **extra}


def resolve(asset_row, own_rows=None, type_datapoints=None, discovered=None, types=TYPES):
    return resolver.resolve(asset_row, own_rows or {}, types=types,
                            type_datapoints=type_datapoints or {}, discovered=discovered)


# ---------------------------------------------------------------- merging


def test_a_types_datapoints_are_the_assets_list():
    result = resolve(packer(), type_datapoints=type_rows(
        state={"name": "State", "values": {"0": "stopped"}},
        glue_temp={"name": "Glue", "unit": "°C"},
        gone={"name": "Gone", "deleted": True},
    ))
    assert result.detail == "" and list(result.datapoints) == ["state", "glue_temp"]
    row = result.datapoints["glue_temp"]
    assert set(row) == {"asset_id", "datapoint_id", "change_detection", "source", *DATAPOINT_COLUMNS}
    assert row["source"] == "type" and row["unit"] == "°C" and row["asset_id"] == "a1"
    assert row["change_detection"] is False


def test_an_own_row_overrides_single_columns_and_merges_values_and_protocol_per_key():
    types = type_rows(state={
        "name": "State", "unit": "", "scale": 1, "address": "DB1.DBW0", "data_type": "INT",
        "values": {"0": "stopped", "1": "running"},
        "protocol": json.dumps({"word_order": "big", "invert": False}),
    })
    rows = own(state={
        "name": None, "unit": "", "scale": 0.5, "change_detection": True,
        "values": json.dumps({"1": "producing", "4": "glue heating up"}),
        "protocol": {"invert": True}, "configured_by": "board",
    })
    row = resolve(packer(), rows, types).datapoints["state"]
    assert row["source"] == "type"
    assert row["name"] == "State"  # null: as the type says
    assert row["scale"] == 0.5  # the asset's value
    assert row["address"] == "DB1.DBW0" and row["data_type"] == "INT"
    assert row["values"] == {"0": "stopped", "1": "producing", "4": "glue heating up"}
    assert row["protocol"] == {"word_order": "big", "invert": True}
    assert row["change_detection"] is True
    assert "configured_by" not in row


def test_a_deleted_own_row_means_no_deviation():
    types = type_rows(speed={"unit": "cartons/min"})
    row = resolve(packer(), own(speed={"unit": "pcs/h", "deleted": True}), types).datapoints["speed"]
    assert row["unit"] == "cartons/min" and row["source"] == "type"


def test_a_datapoint_only_the_asset_has():
    types = type_rows(state={"name": "State"})
    result = resolve(packer(), own(extra={"name": "Extra", "unit": "bar", "address": "DB1.DBD4"}),
                     types)
    assert list(result.datapoints) == ["state", "extra"]
    extra = result.datapoints["extra"]
    assert extra["source"] == "asset" and extra["unit"] == "bar" and extra["address"] == "DB1.DBD4"
    assert resolve(packer(), own(extra={"name": "Extra", "deleted": True}),
                   types).datapoints.keys() == {"state"}


def test_an_untyped_asset_has_discovered_and_own_datapoints():
    discovered = [{"datapoint_id": "rpm", "name": "Speed", "unit": "1/min", "address": "ns=2;s=rpm"}]
    result = resolver.resolve({"asset_id": "a1"}, own(note={"name": "Note"}),
                              types=TYPES, type_datapoints=type_rows(state={}),
                              discovered=discovered)
    assert {dp: row["source"] for dp, row in result.datapoints.items()} == {
        "rpm": "discovered", "note": "asset"}


def test_a_discovered_datapoint_renamed_by_an_own_row():
    discovered = [
        {"datapoint_id": "Xact", "name": "Xact", "unit": "mm", "address": "Xact",
         "protocol": {"category": "SAMPLE"}, "source": "elsewhere", "change_detection": True},
        {"datapoint_id": "mode", "name": "mode"},
        {"name": "no id, dropped"},
        {"datapoint_id": "", "name": "empty id, dropped"},
    ]
    result = resolver.resolve({"asset_id": "a1"}, own(Xact={"name": "X position"}),
                              discovered=discovered)
    assert list(result.datapoints) == ["Xact", "mode"]
    row = result.datapoints["Xact"]
    assert row["name"] == "X position" and row["unit"] == "mm" and row["address"] == "Xact"
    assert row["source"] == "discovered" and row["change_detection"] is False
    assert row["protocol"] == {"category": "SAMPLE"}


def test_the_type_wins_the_source_over_discovery_and_discovery_fills_its_gaps():
    discovered = [{"datapoint_id": "state", "unit": "enum", "address": "found"}]
    row = resolve(packer(), type_datapoints=type_rows(state={"address": "DB1.DBW0"}),
                  discovered=discovered).datapoints["state"]
    assert row["source"] == "type" and row["unit"] == "enum" and row["address"] == "found"


def test_discovered_datapoints_are_capped_at_500():
    discovered = [{"datapoint_id": f"d{i}"} for i in range(DISCOVERED_LIMIT + 112)]
    discovered.append({"datapoint_id": "state"})  # the type has it: does not count
    result = resolve(packer(), own(mine={"name": "Mine"}),
                     type_rows(state={"name": "State"}), discovered=discovered)
    found = [dp for dp, row in result.datapoints.items() if row["source"] == "discovered"]
    assert len(found) == DISCOVERED_LIMIT == 500
    assert found[0] == "d0" and found[-1] == "d499"
    assert "state" in result.datapoints and "mine" in result.datapoints
    assert result.detail == "Discovery found 612 datapoints; the first 500 were kept."


def test_exactly_500_discovered_datapoints_say_nothing():
    discovered = [{"datapoint_id": f"d{i}"} for i in range(DISCOVERED_LIMIT)]
    result = resolver.resolve({"asset_id": "a1"}, {}, discovered=discovered)
    assert len(result.datapoints) == 500 and result.detail == ""


# ------------------------------------------------------------- the type


def test_an_unknown_type_fails_and_names_it():
    result = resolve(packer(asset_type_id="nope"), own(t={"name": "T"}))
    assert result.datapoints is None
    assert result.detail == "The asset type nope does not exist."


def test_a_deleted_type_fails_and_names_it():
    types = {"P200": {"asset_type_id": "P200", "deleted": True}}
    result = resolve(packer(), own(t={"name": "T"}), type_rows(state={}), types=types)
    assert result.datapoints is None
    assert result.detail == "The asset type P200 was deleted."


def test_only_the_assets_own_type_gives_datapoints():
    # Types are flat: the rows of another type never reach the asset.
    types = {**TYPES, "packer": {"asset_type_id": "packer"}}
    datapoints = {**type_rows(glue_temp={}),
                  "packer": {"speed": {"asset_type_id": "packer", "datapoint_id": "speed"}}}
    result = resolve(packer(), type_datapoints=datapoints, types=types)
    assert result.detail == "" and list(result.datapoints) == ["glue_temp"]


# ------------------------------------------------------ address parameters


def test_address_parameters_fill_the_address():
    types = type_rows(state={"address": "DB{db}.DBW0"}, speed={"address": "DB{db}.DBD{offset}"})
    result = resolve(packer(address_params={"db": 11.0, "offset": "4"}), type_datapoints=types)
    assert result.datapoints["state"]["address"] == "DB11.DBW0"
    assert result.datapoints["speed"]["address"] == "DB11.DBD4"
    as_text = resolve(packer(address_params='{"db": 12, "offset": 2.5, "unused": 1}'),
                      type_datapoints=types)
    assert as_text.datapoints["speed"]["address"] == "DB12.DBD2.5"


def test_a_placeholder_in_a_protocol_text_value():
    types = type_rows(power={"address": "holding:3001", "protocol": {
        "slave_id": "{unit}", "nested": {"x": "{unit}"}, "count": 2, "label": "u{unit}/{{raw}}"}})
    row = resolve(packer(address_params={"unit": 7}), type_datapoints=types).datapoints["power"]
    assert row["protocol"] == {"slave_id": "7", "nested": {"x": "{unit}"}, "count": 2,
                               "label": "u7/{raw}"}
    assert row["address"] == "holding:3001"


def test_placeholders_are_filled_nowhere_else():
    types = type_rows(t={"name": "{db}", "description": "{", "address": "x"})
    row = resolve(packer(address_params={"db": 1}), type_datapoints=types).datapoints["t"]
    assert row["name"] == "{db}" and row["description"] == "{"


def test_literal_braces():
    types = type_rows(t={"address": "obj{{{db}}}.{{value}}"})
    row = resolve(packer(address_params={"db": 3}), type_datapoints=types).datapoints["t"]
    assert row["address"] == "obj{3}.{value}"


def test_a_missing_address_parameter_fails_the_asset_and_names_datapoint_and_parameter():
    types = type_rows(ok={"address": "DB{db}.DBW0"}, state={"address": "DB{db}.DBW{word}"})
    result = resolve(packer(address_params={"db": 11}), type_datapoints=types)
    assert result.datapoints is None
    assert "state" in result.detail and "'word'" in result.detail


def test_a_parameter_in_an_own_row_is_filled_and_checked():
    row = resolve(packer(address_params={"db": 5}),
                  own(x={"address": "DB{db}.DBX0.0"})).datapoints["x"]
    assert row["address"] == "DB5.DBX0.0"
    result = resolve(packer(), own(x={"protocol": {"slave_id": "{unit}"}}))
    assert result.datapoints is None
    assert "Datapoint x" in result.detail and "protocol key slave_id" in result.detail
    assert "'unit'" in result.detail


def test_malformed_placeholders_fail_the_asset():
    for address, bad in [("DB{db.DBW0", "'{'"), ("DB}1", "'}'"), ("DB{Db}.DBW0", "'Db'"),
                         ("DB{}.DBW0", "''"), ("DB{d-b}", "'d-b'")]:
        result = resolve(packer(address_params={"db": 1, "Db": 1}),
                         type_datapoints=type_rows(state={"address": address}))
        assert result.datapoints is None, address
        assert result.detail.startswith("Datapoint state:") and bad in result.detail, result.detail


def test_a_parameter_that_is_not_text_or_a_number_fails():
    result = resolve(packer(address_params={"db": [1]}),
                     type_datapoints=type_rows(state={"address": "DB{db}"}))
    assert result.datapoints is None and "'db'" in result.detail


def test_restored_discovered_rows_keep_their_literal_braces():
    resolved = {"source": "discovered", "datapoint_id": "t", "address": "a{b}",
                "protocol": {"path": "x}"}, "name": "T"}
    restored = resolver.restore_discovered([resolved, {"source": "type", "datapoint_id": "u"}])
    assert [entry["datapoint_id"] for entry in restored] == ["t"]
    row = resolver.resolve({"asset_id": "a1"}, {}, discovered=restored).datapoints["t"]
    assert row["address"] == "a{b}" and row["protocol"] == {"path": "x}"} and row["name"] == "T"


# ------------------------------------- address parameters as users type them


def test_address_parameters_typed_as_text_fill_the_address():
    types = type_rows(state={"address": "DB{db}.DBW0"}, power={
        "address": "holding:3001", "protocol": {"slave_id": "{unit}"}})
    for typed in ("db=11, unit=3", " DB = 11 ; unit=3 ", "db=11\nunit=3", '{"db": 11, "unit": 3}',
                  {"db": 11, "unit": 3}):
        result = resolve(packer(address_params=typed), type_datapoints=types)
        assert result.detail == "", typed
        assert result.datapoints["state"]["address"] == "DB11.DBW0", typed
        assert result.datapoints["power"]["protocol"] == {"slave_id": "3"}, typed


def test_the_text_form_reads_numbers_text_and_quotes():
    parse = resolver.parse_address_params
    assert parse("db=11, offset=2.5, line=Line 2, code=007, sign=-4") == {
        "db": 11, "offset": 2.5, "line": "Line 2", "code": "007", "sign": -4}
    assert parse('node="ns=2;s=Line, 1", tag=\'a "b"\'') == {
        "node": "ns=2;s=Line, 1", "tag": 'a "b"'}
    assert parse("name=it's") == {"name": "it's"}
    for empty in (None, "", "  ", "{}", {}):
        assert parse(empty) == {}, empty
    # a JSON object keeps its names and values as they are, checked where
    # a placeholder uses them, as before
    assert parse('{"Db": [1]}') == {"Db": [1]}


def test_text_that_is_no_address_parameters_is_refused_with_the_reason():
    parse = resolver.parse_address_params
    for text, says in [("db", "not a name=value pair"), ("=3", "not a name=value pair"),
                       ("db=", "has no value"), ("db=1, DB=2", "given twice"),
                       ("d-b=1", "no valid address parameter name"),
                       ('x="abc', "not closed"), ("{db: 11}", "no JSON object"),
                       (11, "neither text"), (["db"], "neither text")]:
        try:
            parse(text)
        except resolver.AddressParamsError as e:
            assert says in str(e), (text, str(e))
            assert isinstance(e, ValueError) and isinstance(e, ResolveError)
        else:
            raise AssertionError(f"{text!r} was read")


def test_the_text_form_reads_back_what_it_writes():
    fmt, parse = resolver.format_address_params, resolver.parse_address_params
    for params in ({"db": 11, "unit": 3}, {"offset": 2.5}, {"line": "Line 2"},
                   {"node": "ns=2;s=A,B"}, {"code": "007"}, {"text": "11"}, {"q": 'say "hi"'},
                   {"pad": " x "}, {}):
        assert parse(fmt(params)) == params, params
    assert fmt({"db": 11, "unit": 3}) == "db=11, unit=3"
    assert fmt({"db": 11.0}) == "db=11"


def test_unreadable_parameters_fail_only_an_asset_that_needs_one():
    needs = type_rows(state={"address": "DB{db}.DBW0"})
    result = resolve(packer(address_params="db 11"), type_datapoints=needs)
    assert result.datapoints is None
    assert result.detail.startswith("The address parameters cannot be read:")
    assert "not a name=value pair" in result.detail
    # a list without placeholders is collected, and the detail says why the
    # parameters are of no use
    plain = resolve(packer(address_params="db 11"), type_datapoints=type_rows(state={"address": "DB1.DBW0"}))
    assert plain.datapoints["state"]["address"] == "DB1.DBW0"
    assert plain.detail.startswith("The address parameters cannot be read:")


# ---------------------------------------------------------------- collect


def test_collect_is_true_unless_a_source_says_false():
    result = resolve(packer(), type_datapoints=type_rows(state={"name": "State"}))
    assert result.datapoints["state"]["collect"] is True


def test_collect_merges_like_the_other_columns_and_false_wins_over_true():
    types = type_rows(
        state={"name": "State", "collect": False},
        speed={"name": "Speed"},
        glue={"name": "Glue", "collect": False},
    )
    discovered = [{"datapoint_id": "speed", "collect": False}, {"datapoint_id": "door", "collect": False}]
    rows = own(glue={"collect": True}, door={"collect": None}, extra={"address": "X", "collect": "false"})
    got = resolve(packer(), rows, types, discovered).datapoints
    assert got["state"]["collect"] is False  # the type's default
    assert got["speed"]["collect"] is False  # discovery over the type
    assert got["glue"]["collect"] is True  # the asset's own row over the type
    assert got["door"]["collect"] is False  # null: as discovery says
    assert got["extra"]["collect"] is False  # text "false"


def test_collects_is_null_safe():
    assert resolver.collects({}) and resolver.collects({"collect": None})
    assert resolver.collects({"collect": True}) and resolver.collects({"collect": ""})
    assert not resolver.collects({"collect": False}) and not resolver.collects({"collect": " False "})
