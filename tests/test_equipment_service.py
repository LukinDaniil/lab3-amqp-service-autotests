def test_exact_stock_in_results_queue(request_equipment):
    result = request_equipment("ноутбук", 4, use_reply_to=False)

    assert result["status"] == "matched"
    assert result["equipment_id"] == 5
    assert result["room"] == "Б-201"
    assert result["available_quantity"] == 4


def test_selects_smallest_sufficient_stock_and_lowest_id(request_equipment):
    result = request_equipment("проектор", 4)

    assert result["status"] == "matched"
    assert result["equipment_id"] == 2
    assert result["room"] == "А-102"
    assert result["available_quantity"] == 5


def test_stock_is_insufficient_in_each_room(request_equipment):
    result = request_equipment("проектор", 9)

    assert result["status"] == "insufficient_stock"
    assert "equipment_id" not in result


def test_unknown_equipment_type(request_equipment):
    result = request_equipment("принтер", 1)

    assert result["status"] == "not_found"
    assert "equipment_id" not in result


def test_rejects_zero_quantity(request_equipment):
    result = request_equipment("проектор", 0)

    assert result["status"] == "invalid_request"
    assert "quantity должно быть целым числом" in result["error"]
