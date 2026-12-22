"""测试 Worker CLI 参数前置强校验、日志保存与配置传递。"""
import logging
from unittest.mock import MagicMock, patch

import pytest

from src.worker.cli import build_arg_parser, main as cli_main, validate_args
from src.worker.controller import WorkerConfig


BASE_VALID_ARGS = [
    "--vmindex", "0",
    "--target", "7704666294802123554",
    "--expected-anchor-uid", "900001",
    "--output-dir", "./test_out",
]


def test_cli_parser_rejects_segment_greater_than_duration(capsys):
    """当 segment_duration 大于 total_duration (且 total_duration > 0) 时，必须以退出码 2 阻断退出。"""
    parser = build_arg_parser()
    args = parser.parse_args([
        *BASE_VALID_ARGS,
        "--segment-duration", "120",
        "--total-duration", "60",
    ])
    with pytest.raises(SystemExit) as exc_info:
        validate_args(args)
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--segment-duration" in err and "不能大于" in err


def test_cli_parser_rejects_negative_or_zero_values(capsys):
    """当 segment_duration <= 0、total_duration < 0 或 vmindex < 0 时，必须以退出码 2 阻断并指出具体参数。"""
    parser = build_arg_parser()

    args_zero_seg = parser.parse_args([*BASE_VALID_ARGS, "--segment-duration", "0"])
    with pytest.raises(SystemExit) as exc_info:
        validate_args(args_zero_seg)
    assert exc_info.value.code == 2
    assert "--segment-duration" in capsys.readouterr().err

    args_neg_duration = parser.parse_args([*BASE_VALID_ARGS, "--total-duration", "-10"])
    with pytest.raises(SystemExit) as exc_info:
        validate_args(args_neg_duration)
    assert exc_info.value.code == 2
    assert "--total-duration" in capsys.readouterr().err

    args_neg_vm = parser.parse_args([
        "--vmindex", "-1",
        "--target", "7704666294802123554",
        "--expected-anchor-uid", "900001",
        "--output-dir", "./test_out",
    ])
    with pytest.raises(SystemExit) as exc_info:
        validate_args(args_neg_vm)
    assert exc_info.value.code == 2
    assert "--vmindex" in capsys.readouterr().err


def test_cli_parser_rejects_empty_target(capsys):
    """当 target 仅包含空白字符或为空时，必须以退出码 2 阻断退出。"""
    parser = build_arg_parser()
    args = parser.parse_args([
        "--vmindex", "0",
        "--target", "   ",
        "--output-dir", "./test_out",
        "--allow-unconfirmed-identity",
    ])
    with pytest.raises(SystemExit) as exc_info:
        validate_args(args)
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--target" in err and "不能为空" in err


def test_cli_parser_accepts_valid_parameters():
    """合规参数正常放行，无异常。"""
    parser = build_arg_parser()
    args = parser.parse_args([
        "--vmindex", "2",
        "--target", "7704666294802123554",
        "--expected-anchor-uid", "900001",
        "--output-dir", "./output",
        "--segment-duration", "60",
        "--total-duration", "180",
    ])
    validate_args(args)


def test_cli_parser_window_modes():
    """验证窗口模式参数 (foreground/bottom/offscreen/hidden) 及位置坐标解析。"""
    parser = build_arg_parser()

    args_bottom = parser.parse_args([
        "--vmindex", "2",
        "--target", "room_1",
        "--output-dir", "./output",
        "--window-mode", "bottom",
    ])
    assert args_bottom.window_mode == "bottom"

    args_offscreen = parser.parse_args([
        "--vmindex", "2",
        "--target", "room_1",
        "--output-dir", "./output",
        "--window-mode", "offscreen",
        "--window-pos-x", "-2500",
        "--window-pos-y", "100",
    ])
    assert args_offscreen.window_mode == "offscreen"
    assert args_offscreen.window_pos_x == -2500
    assert args_offscreen.window_pos_y == 100

    with pytest.raises(SystemExit):
        parser.parse_args([
            "--vmindex", "2",
            "--target", "room_1",
            "--output-dir", "./output",
            "--window-mode", "invalid_mode",
        ])


def test_cli_passes_allow_unconfirmed_identity_to_config(tmp_path):
    """验证 --allow-unconfirmed-identity 开关正确传入 WorkerConfig。"""
    argv = [
        "--vmindex", "2",
        "--target", "12345",
        "--output-dir", str(tmp_path / "out"),
        "--allow-unconfirmed-identity",
    ]
    with patch("src.worker.cli.WorkerController") as mock_ctrl_cls:
        mock_ctrl = MagicMock()
        mock_ctrl.run.return_value = 0
        mock_ctrl_cls.return_value = mock_ctrl

        assert cli_main(argv) == 0
        passed_config: WorkerConfig = mock_ctrl_cls.call_args[1]["config"]
        assert passed_config.allow_unconfirmed_identity is True


def test_log_file_receives_worker_logs_and_handler_is_removed(tmp_path, caplog):
    """验证 --log-file 将运行日志另存文件并在退出后恢复根记录器。"""
    caplog.set_level(logging.INFO)
    log_path = tmp_path / "events" / "job.log"
    root = logging.getLogger()
    before = list(root.handlers)

    def run():
        logging.getLogger("src.worker.controller").info("切片封口完成 seg_001")
        return 0

    with patch("src.worker.cli.WorkerController") as ctrl_cls:
        ctrl_cls.return_value.run.side_effect = run
        assert cli_main([
            "--vmindex", "2", "--target", "12345", "--output-dir", str(tmp_path / "out"),
            "--log-file", str(log_path), "--target-kind", "room_id", "--expected-anchor-uid", "456",
        ]) == 0
    assert root.handlers == before
    content = log_path.read_text(encoding="utf-8")
    assert "[INFO] (Worker) 切片封口完成 seg_001" in content


def test_cli_capture_quality_defaults_passing_and_validation(tmp_path, capsys):
    """验证 --max-size、--bit-rate 与 --max-fps 默认值、合规透传以及非法值以退出码 2 阻断。"""
    with patch("src.worker.cli.WorkerController") as ctrl_cls:
        ctrl_cls.return_value.run.return_value = 0
        assert cli_main([*BASE_VALID_ARGS, "--output-dir", str(tmp_path / "out")]) == 0
        cfg_default: WorkerConfig = ctrl_cls.call_args[1]["config"]
        assert cfg_default.capture_max_size == 1280
        assert cfg_default.capture_bit_rate == "2M"
        assert cfg_default.capture_max_fps == 30

        assert cli_main([
            *BASE_VALID_ARGS, "--output-dir", str(tmp_path / "out2"),
            "--max-size", "1920", "--bit-rate", "2500K", "--max-fps", "60",
        ]) == 0
        cfg_custom: WorkerConfig = ctrl_cls.call_args[1]["config"]
        assert cfg_custom.capture_max_size == 1920
        assert cfg_custom.capture_bit_rate == "2500K"
        assert cfg_custom.capture_max_fps == 60

    parser = build_arg_parser()
    for bad_args, expected_flag in (
        (["--max-size", "359"], "--max-size"),
        (["--max-size", "4097"], "--max-size"),
        (["--bit-rate", "0M"], "--bit-rate"),
        (["--bit-rate=-4M"], "--bit-rate"),
        (["--bit-rate", "8G"], "--bit-rate"),
        (["--bit-rate", "fast"], "--bit-rate"),
        (["--max-fps", "14"], "--max-fps"),
        (["--max-fps", "61"], "--max-fps"),
    ):
        parsed = parser.parse_args([*BASE_VALID_ARGS, *bad_args])
        with pytest.raises(SystemExit) as exc_info:
            validate_args(parsed)
        assert exc_info.value.code == 2
        assert expected_flag in capsys.readouterr().err
