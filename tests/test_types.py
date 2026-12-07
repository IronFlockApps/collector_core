"""Assets of a type, on the collector: the list comes from the type, address
parameters make it concrete per asset, a change to the type reaches every
asset of it, and demo mode produces values for every datapoint of the type.
"""

from fakes import (
    FakeIF,
    asset,
    asset_type,
    collector,
    connection,
    datapoint,
    iso,
    settle,
    start,
    stop,
    type_datapoint,
    until,
)

P200 = "packer_p200"


def _packers(connection_columns=None, own=()):
    """The plan's example: two packers of one type on one line PLC, each with
    its own data block."""
    return {
        "connections": [connection("line1_plc", **(connection_columns or {}))],
        "asset_types": [asset_type(P200, name="Packer P200")],
        "asset_type_datapoints": [
            type_datapoint(P200, "state", name="State", address="DB{db}.DBW0",
                           values={"0": "stopped", "1": "running", "4": "glue heating up"},
                           demo_value="1", demo_variance=0),
            type_datapoint(P200, "glue_temp", name="Glue temperature", unit="°C",
                           address="DB{db}.DBD2", data_type="REAL",
                           demo_value="180", demo_variance=0),
            type_datapoint(P200, "carton_count", name="Cartons", unit="pcs",
                           address="DB{db}.DBD6"),
        ],
        "asset_instances": [
            asset("packer-01", connection_id="line1_plc", asset_type_id=P200,
                  address_params={"db": 11}),
            asset("packer-02", connection_id="line1_plc", asset_type_id=P200,
                  address_params='{"db": 12}'),
        ],
        "asset_datapoints": list(own),
    }


def _resolved(fake, asset_id):
    return {row["datapoint_id"]: row for row in fake.writes("resolved_datapoints")
            if row["asset_id"] == asset_id}


async def test_two_packers_of_one_type_on_one_connection():
    fake = FakeIF(rows=_packers())
    c = collector(fake)
    await start(c)
    await until(lambda: {row["asset_id"] for row in fake.writes("measurements")}
                == {"packer-01", "packer-02"})
    await stop(c)
    one, two = _resolved(fake, "packer-01"), _resolved(fake, "packer-02")
    assert one["state"]["address"] == "DB11.DBW0" and two["state"]["address"] == "DB12.DBW0"
    assert one["glue_temp"]["address"] == "DB11.DBD2" and two["glue_temp"]["address"] == "DB12.DBD2"
    assert {row["source"] for row in [*one.values(), *two.values()]} == {"type"}
    assert one["state"]["values"] == {"0": "stopped", "1": "running", "4": "glue heating up"}
    assert one["state"]["connection_id"] == "line1_plc" and one["state"]["gateway_id"] == 1
    # One session reads both packers with their own addresses.
    assert len(c.adapter.sessions) == 1
    _, entries = c.adapter.reads[0]
    addresses = {entry["asset"]["asset_id"]: sorted(dp["address"] for dp in entry["datapoints"])
                 for entry in entries}
    assert addresses == {"packer-01": ["DB11.DBD2", "DB11.DBD6", "DB11.DBW0"],
                         "packer-02": ["DB12.DBD2", "DB12.DBD6", "DB12.DBW0"]}
    assert fake.statuses("packer-01") == ["online"]
    assert fake.writes("asset_status")[0]["resolve_detail"] == ""


async def test_a_change_to_a_type_datapoint_reaches_every_asset_of_the_type():
    own = [datapoint("packer-02", "glue_temp", unit="°F", name=None)]
    fake = FakeIF(rows={**_packers(own=own),
                        "asset_instances": _packers()["asset_instances"] + [
                            asset("other", connection_id="line1_plc")],
                        "asset_datapoints": own + [datapoint("other", "t")]})
    c = collector(fake)
    await start(c)
    assert _resolved(fake, "packer-02")["glue_temp"]["unit"] == "°F"
    written = len(fake.writes("resolved_datapoints"))

    await fake.deliver("asset_type_datapoints", type_datapoint(
        P200, "glue_temp", tsp=iso(5), name="Glue", unit="K", address="DB{db}.DBD2",
        data_type="REAL", demo_value="180", demo_variance=0))
    await settle(c)
    rows = fake.writes("resolved_datapoints")[written:]
    # Both packers get the new name; packer-02 keeps its own unit. Nothing
    # else is written: not the unchanged datapoints, not the untyped asset.
    assert sorted((row["asset_id"], row["datapoint_id"], row["name"], row["unit"]) for row in rows) == [
        ("packer-01", "glue_temp", "Glue", "K"), ("packer-02", "glue_temp", "Glue", "°F")]
    written += len(rows)

    await fake.deliver("asset_type_datapoints", type_datapoint(P200, "speed", tsp=iso(6),
                                                               address="DB{db}.DBW10"))
    await settle(c)
    rows = fake.writes("resolved_datapoints")[written:]
    assert sorted((row["asset_id"], row["address"]) for row in rows) == [
        ("packer-01", "DB11.DBW10"), ("packer-02", "DB12.DBW10")]
    written += len(rows)

    await fake.deliver("asset_type_datapoints", type_datapoint(P200, "speed", tsp=iso(7),
                                                               deleted=True))
    await settle(c)
    rows = fake.writes("resolved_datapoints")[written:]
    assert sorted((row["asset_id"], row["datapoint_id"], row["deleted"]) for row in rows) == [
        ("packer-01", "speed", True), ("packer-02", "speed", True)]
    await stop(c)


async def test_a_renamed_type_writes_nothing():
    fake = FakeIF(rows=_packers())
    c = collector(fake)
    await start(c)
    written = len(fake.writes("resolved_datapoints"))
    await fake.deliver("asset_types", asset_type(P200, tsp=iso(5), name="Packer P200 v2"))
    await settle(c)
    await stop(c)
    assert len(fake.writes("resolved_datapoints")) == written


async def test_a_missing_address_parameter_keeps_the_last_list_and_collecting(fast_sleep):
    fake = FakeIF(rows=_packers())
    c = collector(fake)
    await start(c)
    await until(lambda: fake.statuses("packer-01") == ["online"])
    written = len(fake.writes("resolved_datapoints"))

    await fake.deliver("asset_type_datapoints", type_datapoint(
        P200, "state", tsp=iso(5), name="State", address="DB{db}.DBW{word}"))
    await settle(c)
    assert len(fake.writes("resolved_datapoints")) == written  # the last list stays
    assert c.resolved["packer-01"]["state"]["address"] == "DB11.DBW0"
    last = {row["asset_id"]: row for row in fake.writes("asset_status")}
    for asset_id in ("packer-01", "packer-02"):
        assert last[asset_id]["status"] == "online"
        assert "Datapoint state" in last[asset_id]["resolve_detail"]
        assert "'word'" in last[asset_id]["resolve_detail"]

    # Collection goes on with the last list.
    reads = len(c.adapter.reads)
    await until(lambda: len(c.adapter.reads) >= reads + 2)
    _, entries = c.adapter.reads[-1]
    assert {dp["address"] for entry in entries for dp in entry["datapoints"]
            if dp["datapoint_id"] == "state"} == {"DB11.DBW0", "DB12.DBW0"}

    # packer-01 gets the parameter: its list is built again, packer-02 still waits.
    await fake.deliver("asset_instances", asset(
        "packer-01", tsp=iso(6), connection_id="line1_plc", asset_type_id=P200,
        address_params={"db": 11, "word": 4}))
    await settle(c)
    await stop(c)
    assert c.resolved["packer-01"]["state"]["address"] == "DB11.DBW4"
    assert c.resolved["packer-02"]["state"]["address"] == "DB12.DBW0"
    last = {row["asset_id"]: row for row in fake.writes("asset_status")}
    assert last["packer-01"]["resolve_detail"] == ""
    assert "'word'" in last["packer-02"]["resolve_detail"]


async def test_an_asset_of_an_unknown_type_has_no_list_and_says_why():
    fake = FakeIF(rows={**_packers(), "asset_instances": [
        asset("packer-01", connection_id="line1_plc", asset_type_id="nope")]})
    c = collector(fake)
    await start(c)
    await stop(c)
    assert fake.writes("resolved_datapoints") == [] and c.connection_tasks == {}
    (status,) = fake.writes("asset_status")
    assert status["resolve_detail"] == "The asset type nope does not exist."

    # The type appears: the list is built and the message goes away.
    await fake.deliver("asset_types", asset_type("nope", tsp=iso(5)))
    await fake.deliver("asset_type_datapoints", type_datapoint("nope", "t", tsp=iso(5)))
    await settle(c)
    await stop(c)
    assert [row["datapoint_id"] for row in fake.writes("resolved_datapoints")] == ["t"]
    assert fake.writes("asset_status")[-1]["resolve_detail"] == ""


async def test_a_deleted_type_keeps_the_last_list():
    fake = FakeIF(rows=_packers())
    c = collector(fake)
    await start(c)
    written = len(fake.writes("resolved_datapoints"))
    await fake.deliver("asset_types", asset_type(P200, tsp=iso(5), deleted=True))
    await settle(c)
    await stop(c)
    assert len(fake.writes("resolved_datapoints")) == written
    assert sorted(c.resolved["packer-01"]) == ["carton_count", "glue_temp", "state"]
    assert fake.writes("asset_status")[-1]["resolve_detail"] == f"The asset type {P200} was deleted."


async def test_demo_mode_gives_every_datapoint_of_the_type_on_every_asset():
    own = [datapoint("packer-02", "glue_temp", name=None, unit=None, demo_value="150")]
    fake = FakeIF(rows=_packers({"demo_mode": True}, own=own))
    c = collector(fake)
    await start(c)
    await until(lambda: {row["asset_id"] for row in fake.writes("measurements")}
                == {"packer-01", "packer-02"})
    await stop(c)
    assert c.adapter.reads == []  # no I/O
    data = {row["asset_id"]: row["data"] for row in fake.writes("measurements")}
    for asset_id in ("packer-01", "packer-02"):
        assert sorted(data[asset_id]) == ["carton_count", "glue_temp", "state"]
        assert data[asset_id]["state"]["value"] == 1.0
        assert 0.0 <= data[asset_id]["carton_count"]["value"] <= 100.0  # no demo columns
        assert data[asset_id]["glue_temp"]["units"] == "°C"
    assert data["packer-01"]["glue_temp"]["value"] == 180.0  # the type's demo_value
    assert data["packer-02"]["glue_temp"]["value"] == 150.0  # the asset's own
