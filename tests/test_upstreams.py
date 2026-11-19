import os
from pathlib import Path
import pytest
import sys

# Add services/controller to Python path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "services" / "controller"))

from upstreams import write_upstreams_conf, format_upstream_entry


class TestUpstreamsWriter:
    def test_format_upstream_entry(self):
        assert format_upstream_entry("api-1") == "server api-1:8000 max_fails=1 fail_timeout=2s;\n"
        assert format_upstream_entry("api-2:8000") == "server api-2:8000 max_fails=1 fail_timeout=2s;\n"

    def test_write_upstreams_success(self, tmp_path):
        conf_file = tmp_path / "upstreams.conf"
        servers = ["api-1", "api-2", "api-3"]
        result = write_upstreams_conf(str(conf_file), servers)

        assert result is True
        assert conf_file.exists()
        content = conf_file.read_text()
        assert "server api-1:8000 max_fails=1 fail_timeout=2s;\n" in content
        assert "server api-2:8000 max_fails=1 fail_timeout=2s;\n" in content
        assert "server api-3:8000 max_fails=1 fail_timeout=2s;\n" in content

    def test_never_write_empty_upstream_list(self, tmp_path):
        conf_file = tmp_path / "upstreams.conf"
        # Pre-seed file with valid content
        initial_content = "server api-1:8000 max_fails=1 fail_timeout=2s;\n"
        conf_file.write_text(initial_content)

        # Attempting to write empty server list must raise ValueError
        with pytest.raises(ValueError, match="Cannot write empty upstream list"):
            write_upstreams_conf(str(conf_file), [])

        # Verify existing file was not modified or emptied
        assert conf_file.read_text() == initial_content

    def test_temp_file_atomic_replacement(self, tmp_path, monkeypatch):
        conf_file = tmp_path / "upstreams.conf"
        servers = ["api-1", "api-2"]

        replaced = []
        original_replace = os.replace

        def mock_replace(src, dst):
            # Verify temp file exists before replace and contains content
            assert Path(src).exists()
            assert "server api-1:8000" in Path(src).read_text()
            replaced.append((src, dst))
            return original_replace(src, dst)

        monkeypatch.setattr(os, "replace", mock_replace)

        write_upstreams_conf(str(conf_file), servers)
        assert len(replaced) == 1
        assert Path(replaced[0][1]).resolve() == conf_file.resolve()
        assert conf_file.exists()
