from meta_data_factory.cli import build_parser


def test_deribit_options_history_e2e_parser_accepts_institutional_roots():
    parser = build_parser()
    args = parser.parse_args([
        "deribit-options-history-e2e",
        "--currency", "BTC",
        "--interval", "1h",
        "--start", "2023-01-01",
        "--end", "2023-03-01",
        "--raw-root", "rawx",
        "--bronze-root", "bronzex",
        "--silver-root", "silverx",
        "--reuse-raw",
        "--reuse-bronze",
        "--reuse-silver",
        "--memory-guard",
    ])
    assert args.command == "deribit-options-history-e2e"
    assert args.raw_root == "rawx"
    assert args.bronze_root == "bronzex"
    assert args.silver_root == "silverx"
    assert args.reuse_raw is True
    assert args.reuse_bronze is True
    assert args.reuse_silver is True
    assert args.memory_guard is True
