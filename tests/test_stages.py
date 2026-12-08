"""Multi-stage services: a configured service with a 'stage' only claims tickets in
that stage (githash:stage on the DSS server), and jobs get the ticket's stage as
the {stage} template variable."""
import json
import logging

import pytest
from conftest import make_config

from dss_cluster_sched.backend import FakeBackend
from dss_cluster_sched.config import ConfigError, parse_config
from dss_cluster_sched.scheduler import Scheduler
from dss_cluster_sched.session import connect
from dss_cluster_sched.state import RUNNING

STAGES = [{'name': 'gpu'}, {'name': 'cpu'}]


@pytest.fixture(scope='module')
def staged(dss):
    """Register a two-stage service, Dummy-Staged, for the provider."""
    srv = dss['server']
    githash = srv.add_service(dss['admin'], dss['provider'], 'Dummy-Staged',
                              extra={'stages': STAGES})
    return githash


def staged_config(dss, tmp_path, services):
    cfg = make_config(dss, tmp_path)
    cfg['jobs']['dummy']['command'] += ' --stage "{stage}"'
    cfg['services'] = services
    return cfg


def job_spec(rec):
    with open(rec.spec_path) as f:
        return json.load(f)


def provider_client(dss):
    return connect(dss['server'].base_url, dss['session_file'])


def finish_stage(dss, ticket):
    """What a job does: take the ticket for good, then pass it on to the next stage."""
    client = provider_client(dss)
    assert client.dssp_renew_claim(ticket, dss['provider'], 'testsched')
    assert client.dssp_complete_stage(ticket) == 'ready'


def test_stage_in_config(dss, tmp_path):
    cfg = staged_config(dss, tmp_path, {'s': {'name': 'Dummy-Staged', 'stage': 'gpu', 'job': 'dummy'}})
    assert parse_config(cfg).services['s'].stage == 'gpu'

    cfg['services']['s']['stage'] = 'not:valid'
    with pytest.raises(ConfigError, match='stage'):
        parse_config(cfg)


def test_each_stage_goes_to_its_service(dss, staged, tmp_path):
    cfg = staged_config(dss, tmp_path, {
        'st-gpu': {'name': 'Dummy-Staged', 'stage': 'gpu', 'job': 'dummy', 'params': {'atlas': 'G'}},
        'st-cpu': {'name': 'Dummy-Staged', 'stage': 'cpu', 'job': 'dummy', 'params': {'atlas': 'C'}},
    })
    s = Scheduler(parse_config(cfg), FakeBackend())
    t = dss['server'].create_ticket(dss['consumer'], staged)

    # The ticket starts in the gpu stage: only the gpu service's job is submitted
    assert s.cycle() == 1
    [rec] = s.state.all()
    assert (rec.service, rec.stage) == ('st-gpu', 'gpu')
    spec = job_spec(rec)
    assert spec['stage'] == 'gpu' and spec['variables']['stage'] == 'gpu'
    assert '--atlas G ' in spec['command'] and spec['command'].endswith('--stage "gpu"')
    assert s.cycle() == 0

    # The gpu job finishes its stage but is still running (e.g. cleaning up): the
    # ticket is back in the queue for the cpu stage, and gets a job of its own
    s.backend.jobs[rec.native_id]['state'] = RUNNING
    finish_stage(dss, t)
    assert s.cycle() == 1
    recs = {r.stage: r for r in s.state.for_ticket('local', t)}
    assert set(recs) == {'gpu', 'cpu'}
    assert recs['cpu'].service == 'st-cpu'
    assert '--atlas C ' in job_spec(recs['cpu'])['command']

    # A lapsed claim on the cpu stage is re-claimed for the queued cpu job, not
    # submitted again
    dss['server'].sql("update claim_history set expires = strftime('%s','now') - 1 "
                      "where ticket_id = ?", (t,))
    assert s.cycle() == 0
    assert len(s.state.for_ticket('local', t)) == 2


def test_service_without_stage_takes_every_stage(dss, staged, tmp_path):
    cfg = staged_config(dss, tmp_path, {'all': {'name': 'Dummy-Staged', 'job': 'dummy'}})
    s = Scheduler(parse_config(cfg), FakeBackend())
    t = dss['server'].create_ticket(dss['consumer'], staged)
    assert s.cycle() == 1
    finish_stage(dss, t)
    assert s.cycle() == 1
    assert sorted(r.stage for r in s.state.for_ticket('local', t)) == ['cpu', 'gpu']


def test_stage_ignored_when_service_lacks_it(dss, staged, tmp_path, caplog):
    cfg = staged_config(dss, tmp_path, {
        'typo': {'name': 'Dummy-Staged', 'stage': 'gpuu', 'job': 'dummy'},
        'single': {'name': 'Dummy-AtlasA', 'stage': 'gpu', 'job': 'dummy'},
        'atlas-b': {'name': 'Dummy-AtlasB', 'job': 'dummy'},
    })
    s = Scheduler(parse_config(cfg), FakeBackend())
    dss['server'].create_ticket(dss['consumer'], staged)
    dss['server'].create_ticket(dss['consumer'], dss['githashes']['Dummy-AtlasA'])
    tb = dss['server'].create_ticket(dss['consumer'], dss['githashes']['Dummy-AtlasB'])
    with caplog.at_level(logging.WARNING):
        assert s.cycle() == 1
        s.cycle()
    [rec] = s.state.all()
    assert (rec.ticket, rec.stage) == (tb, None)
    assert job_spec(rec)['variables']['stage'] == ''
    warnings = [r.getMessage() for r in caplog.records if 'has no stage' in r.getMessage()]
    assert len(warnings) == 2        # once per service, not every cycle


def test_dry_run_shows_stage(dss, staged, tmp_path, capsys):
    cfg = staged_config(dss, tmp_path, {'st-gpu': {'name': 'Dummy-Staged', 'stage': 'gpu', 'job': 'dummy'}})
    s = Scheduler(parse_config(cfg), FakeBackend())
    dss['server'].create_ticket(dss['consumer'], staged)
    assert s.cycle(dry_run=True) == 1
    assert 'st-gpu (Dummy-Staged, stage gpu): 1 ready ticket(s); would claim' in capsys.readouterr().out
