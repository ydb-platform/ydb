from unittest.mock import Mock, patch

import pytest

from topic_partition_moves import PartitionMoves, leaders, topic_tablets


def description(ids=(101, 102, 103, 104)):
    return {"PersQueueGroup": {
        "BalancerTabletID": "105",
        "Partitions": [{"PartitionId": i, "TabletId": str(t)} for i, t in reversed(list(enumerate(ids)))],
    }}


def leader(tablet, node, generation):
    return {"TabletID": str(tablet), "NodeID": node, "Generation": generation, "TabletType": 20, "VolatileState": 4}


@pytest.mark.parametrize("ids", [(1, 2, 3), (1, 2, 3, 0), (1, 2, 2, 3), (1, 2, 3, 105)])
def test_invalid_topic(ids):
    with pytest.raises(ValueError):
        topic_tablets(description(ids))


def test_filter_leaders():
    rows = [leader(101, 1, 2), leader(555, 3, 5), dict(leader(102, 3, 2), FollowerID=1),
            dict(leader(103, 1, 4), VolatileState=1), dict(leader(104, 3, 4), TabletType=21)]
    assert leaders({"Tablets": rows}, topic_tablets(description())) == {101: (1, 2)}


@pytest.fixture
def scenario():
    with patch("topic_partition_moves.YdbCluster._get_service_url", return_value="http://localhost:8765"):
        moves = PartitionMoves("/Root/db", "test_prefix")
    moves.describe = Mock(return_value=description())
    moves.get = Mock(side_effect=[
        {"Tablets": [leader(101, 1, 9), leader(102, 2, 7), leader(103, 2, 2), leader(104, 1, 1)]},
        {"Tablets": [leader(101, 2, 9)]},
        {"Tablets": [leader(101, 2, 10)]},
    ])
    return moves


@patch("topic_partition_moves.requests.post")
def test_recheck_ownership(post, scenario):
    scenario.describe.return_value = description((201, 202, 203, 204))
    with pytest.raises(RuntimeError, match="Topic changed"):
        scenario.move(88, topic_tablets(description()), 0)
    post.assert_not_called()


@patch("topic_partition_moves.requests.post")
def test_move_requires_new_generation(post, scenario):
    post.return_value.json.return_value = {}
    scenario.move(88, topic_tablets(description()), 0)
    scenario.describe.assert_called_once_with("/Root/db/test_prefix/topic")
    post.assert_called_once()
    assert post.call_args.kwargs["params"] == {"TabletID": 88, "page": "MoveTablet", "tablet": 101, "node": 2, "wait": 0}
    assert scenario.events[0]["new_generation"] == 10
    assert scenario.get.call_count == 3


def test_two_hour_schedule(scenario):
    scenario.describe.side_effect = [description(), {"DomainDescription": {"SharedHive": "88"}}]
    scenario.move = Mock()
    scenario.stop.wait = Mock(return_value=False)
    scenario.run(7200)
    assert [call.args[2] for call in scenario.move.call_args_list] == list(range(12))
    assert all(call.args[:2] == (88, (101, 102, 103, 104)) for call in scenario.move.call_args_list)
