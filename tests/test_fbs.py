import pytest

from app.fbs import MarkedOrders, parse_code, read_codes


def test_codes_keep_group_separator_and_reserve_by_serial(tmp_path):
    source = tmp_path / 'marking-codes.txt'
    core = '010123456789012321serial'
    full = core + '\x1d93checksum'
    other = '010123456789012321other\x1d93checksum'
    source.write_bytes(('\ufeff' + full + '\r\n\r\n' + core + '\r\n' + other).encode())

    codes = list(read_codes(source).values())

    assert [code.value for code in codes] == [full, other]
    assert codes[0].gtin == '01234567890123'
    assert codes[0].identity == parse_code(core).identity
    assert full not in repr(codes[0])


def test_malformed_marking_code_does_not_echo_input(tmp_path):
    source = tmp_path / 'marking-codes.txt'
    source.write_text('broken-sensitive-data', encoding='utf-8')

    with pytest.raises(ValueError) as error:
        read_codes(source)

    assert 'broken-sensitive-data' not in str(error.value)


def test_fbs_observes_matching_orders_before_first_mytishchi_put(tmp_path):
    class WB:
        def fbs_request(self, method, path):
            assert (method, path) == ('GET', '/api/v3/orders/new')
            return {'orders': [{'id': 12, 'article': 'TS-0156', 'warehouseId': 454567},
                               {'id': 13, 'article': 'OTHER', 'warehouseId': 454567}]}

    worker = MarkedOrders(tmp_path / 'service.sqlite3', WB(), tmp_path / 'missing.txt',
                          ready=lambda: False)
    worker.initialize()
    worker.poll()

    assert worker.observed_orders
    assert [(order['id'], order['state']) for order in worker.status['orders']] == [(12, 'observed')]
    with worker._database() as db:
        assert db.execute('SELECT count(*) FROM fbs_orders').fetchone()[0] == 0


def test_missing_codes_file_is_reported_without_mutation(tmp_path):
    class WB:
        def fbs_request(self, method, path):
            assert (method, path) == ('GET', '/api/v3/orders/new')
            return {'orders': []}

    worker = MarkedOrders(tmp_path / 'service.sqlite3', WB(), tmp_path / 'marking-codes.txt')
    worker.initialize()
    worker.poll()
    assert worker.status['waiting'] == 'FileNotFoundError'
    assert worker.status['orders'] == []


def test_fbs_keeps_one_supply_and_free_code_for_an_incompatible_order(tmp_path):
    class WB:
        def __init__(self):
            self.created = 0
            self.members = []
            self.labels = {}
            self.orders = {
                order_id: {'id': order_id, 'article': 'TS-0156', 'warehouseId': warehouse,
                           'cargoType': 1, 'requiredMeta': ['sgtin'], 'skus': ['1234567890123']}
                for order_id, warehouse in [(1, 454567), (2, 454567), (3, 176488)]
            }

        def fbs_request(self, method, path, body=None, *, status=200):
            if method == 'GET' and path == '/api/v3/orders/new':
                return {'orders': list(self.orders.values())}
            if method == 'POST' and path == '/api/v3/supplies':
                assert status == 201
                self.created += 1
                return {'id': 'WB-GI-100'}
            if method == 'PATCH' and path == '/api/marketplace/v3/supplies/WB-GI-100/orders':
                assert status == 204
                self.members.extend(body['orders'])
                for order_id in body['orders']:
                    del self.orders[order_id]
                return None
            if method == 'POST' and path == '/api/marketplace/v3/orders/meta':
                order_id = body['orders'][0]
                label = self.labels.get(order_id)
                return {'orders': [{'id': order_id, 'metaDetails': [
                    {'key': 'sgtin', 'decision': 'filled' if label else 'required', 'value': label},
                ]}]}
            if method == 'PUT' and path.endswith('/meta/sgtin'):
                assert status == 204
                order_id = int(path.split('/')[4])
                self.labels[order_id] = body['sgtins']
                return None
            raise AssertionError((method, path))

    source = tmp_path / 'marking-codes.txt'
    source.write_text('\n'.join(f'010123456789012321serial{n}\x1d93sum' for n in range(3)), encoding='utf-8')
    wb = WB()
    path = tmp_path / 'service.sqlite3'
    worker = MarkedOrders(path, wb, source)
    worker.initialize()
    worker.poll()
    restarted = MarkedOrders(path, wb, source)
    restarted.poll()
    restarted.poll()

    assert wb.created == 1
    assert wb.members == [1, 2]
    assert wb.labels.keys() == {1, 2}
    assert wb.labels[1] != wb.labels[2]
    assert [(order['id'], order['state']) for order in restarted.status['orders']] == [
        (1, 'linked'), (2, 'linked'), (3, 'held'),
    ]
    assert restarted.status['available_codes'] == 1


@pytest.mark.parametrize(('decision', 'state'), [
    ('filled', 'linked'),
    ('sgtinIntroduced', 'linked'),
    ('sgtinSoldB2B', 'linked'),
    ('pending', 'sent'),
    ('deadlineExceeded', 'sent'),
    ('sgtinInvalidFormat', 'blocked'),
    ('sgtinWrittenOff', 'blocked'),
    ('unknown', 'sent'),
])
def test_fbs_distinguishes_stored_sgtin_from_validation(tmp_path, decision, state):
    code = parse_code('010123456789012321serial\x1d93sum')

    class WB:
        def fbs_request(self, method, path, body):
            assert (method, path, body) == ('POST', '/api/marketplace/v3/orders/meta', {'orders': [1]})
            return {'orders': [{'id': 1, 'metaDetails': [
                {'key': 'sgtin', 'decision': decision, 'value': [code.value]},
            ]}]}

    worker = MarkedOrders(tmp_path / 'service.sqlite3', WB(), tmp_path / 'marking-codes.txt')
    worker.initialize()
    with worker._database() as db:
        db.execute('INSERT INTO fbs_orders VALUES (?, ?, ?, ?, ?, ?, NULL)',
                   (1, 'TS-0156', 454567, 'group', code.identity, 'sent'))

    worker._link(1, code, 'sent')
    worker._publish({code.identity: code}, [], None)

    assert worker.status['orders'][0]['state'] == state
    assert code.value not in str(worker.status)
