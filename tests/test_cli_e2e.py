from streampulse import persistence
from streampulse.cli import main


def test_end_to_end_cli_pipeline(tmp_path, capsys):
    log_dir = tmp_path / "broker_log"
    db_path = tmp_path / "streampulse.db"
    reports_dir = tmp_path / "reports"

    rc = main(
        [
            "produce",
            "--log-dir",
            str(log_dir),
            "--count",
            "300",
            "--seed",
            "123",
            "--malformed-rate",
            "0.05",
            "--duplicate-rate",
            "0.05",
        ]
    )
    assert rc == 0

    rc = main(["consume", "--log-dir", str(log_dir), "--db", str(db_path)])
    assert rc == 0
    consume_out = capsys.readouterr().out
    assert "Consumer stats" in consume_out

    rc = main(["stats", "--db", str(db_path)])
    assert rc == 0
    stats_out = capsys.readouterr().out
    assert "processed_events" in stats_out

    rc = main(["report", "--db", str(db_path), "--reports-dir", str(reports_dir)])
    assert rc == 0
    report_path = reports_dir / "execution_report.md"
    assert report_path.exists()
    content = report_path.read_text(encoding="utf-8")
    assert "StreamPulse Execution Report" in content

    conn = persistence.get_connection(db_path)
    summary = persistence.get_summary(conn)
    accounted_for = (
        summary["processed_events"] + summary["rejected_events"] + summary["dead_lettered_events"]
    )
    assert accounted_for <= 300
    assert summary["processed_events"] > 0
    conn.close()


def test_consume_is_idempotent_on_rerun_with_no_new_events(tmp_path):
    log_dir = tmp_path / "broker_log"
    db_path = tmp_path / "streampulse.db"

    main(["produce", "--log-dir", str(log_dir), "--count", "50", "--seed", "77"])
    main(["consume", "--log-dir", str(log_dir), "--db", str(db_path)])

    conn = persistence.get_connection(db_path)
    first_summary = persistence.get_summary(conn)
    conn.close()

    # rerun consume against the same (now fully-drained) topic
    main(["consume", "--log-dir", str(log_dir), "--db", str(db_path)])

    conn = persistence.get_connection(db_path)
    second_summary = persistence.get_summary(conn)
    conn.close()

    assert second_summary["processed_events"] == first_summary["processed_events"]
    assert second_summary["total_sales"] == first_summary["total_sales"]
