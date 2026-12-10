"""Tests for overture_core.scrub: redaction of logs, run config, and prose."""

from overture_core.scrub import REDACTED, scrub_config, scrub_lines, scrub_logs

PEM = (
    "-----BEGIN RSA PRIVATE KEY-----\n"
    "MIIEowIBAAKCAQEA0Z3VS5JJcds3xfn/ygWyF8PbnGy0AN+nsYXrDB7YtVQ9XQ==\n"
    "-----END RSA PRIVATE KEY-----"
)


class TestScrubLogs:
    def test_json_quoted_key_and_value(self) -> None:
        out = scrub_logs('conf: {"password": "hunter2", "region": "us"}')
        assert out is not None
        assert "hunter2" not in out
        assert '"region": "us"' in out

    def test_single_quoted_python_repr(self) -> None:
        out = scrub_logs("{'api_key': 'abc123', 'n': 1}")
        assert out is not None
        assert "abc123" not in out
        assert "'n': 1" in out

    def test_bare_key_value_still_redacted(self) -> None:
        out = scrub_logs("export AWS_SESSION_TOKEN=FwoGZXIvYXdzEBYaDHk")
        assert out is not None
        assert "FwoGZXIvYXdzEBYaDHk" not in out

    def test_github_app_installation_token(self) -> None:
        out = scrub_logs("ghs_ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghij")
        assert out is not None
        assert "ghs_" not in out

    def test_pem_block_in_text_is_redacted(self) -> None:
        out = scrub_logs(f"loaded key:\n{PEM}\ndone")
        assert out is not None
        assert "MIIEowIBAAKCAQEA" not in out
        assert "BEGIN RSA PRIVATE KEY" not in out
        assert out.endswith("done")

    def test_truncated_pem_block_is_redacted_to_end(self) -> None:
        head = "\n".join(PEM.splitlines()[:2])
        out = scrub_logs(f"partial\n{head}")
        assert out is not None
        assert "MIIEowIBAAKCAQEA" not in out
        assert out.startswith("partial")

    def test_preserves_normal_text(self) -> None:
        text = "ERROR: NullPointerException at line 42; token_count=7"
        assert scrub_logs(text) == text

    def test_none_and_empty(self) -> None:
        assert scrub_logs(None) is None
        assert scrub_logs("") == ""


class TestScrubLines:
    def test_pem_spread_over_lines_is_redacted(self) -> None:
        out = scrub_lines(["start", *PEM.splitlines(), "end"])
        assert out[0] == "start"
        assert out[-1] == "end"
        assert not any("MIIEowIBAAKCAQEA" in line for line in out)

    def test_line_count_preserved_without_secrets(self) -> None:
        lines = ["a", "", "b"]
        assert scrub_lines(lines) == lines

    def test_per_line_secrets(self) -> None:
        assert scrub_lines(["password=hunter2", "ok"]) == [REDACTED, "ok"]


class TestScrubConfig:
    def test_secret_looking_keys_redacted_whole(self) -> None:
        conf = {"db_password": "plain-text", "region": "us", "token": "t"}
        assert scrub_config(conf) == {
            "db_password": REDACTED,
            "region": "us",
            "token": REDACTED,
        }

    def test_nested_structures(self) -> None:
        conf = {
            "spark": {"conf": [{"aws_secret_access_key": "x"}, "y"]},
            "note": "password=hunter2 in the note",
        }
        out = scrub_config(conf)
        assert isinstance(out, dict)
        assert "hunter2" not in str(out["note"])
        assert out["spark"] == {
            "conf": [{"aws_secret_access_key": REDACTED}, "y"],
        }

    def test_non_string_scalars_untouched(self) -> None:
        conf = {"workers": 10, "dry_run": False, "x": None}
        assert scrub_config(conf) == conf

    def test_tuples_become_lists(self) -> None:
        assert scrub_config(("a", ("b",))) == ["a", ["b"]]


class TestScrubRegressions:
    def test_secret_key_name(self) -> None:
        out = scrub_logs("SECRET_KEY=supersecretvalue")
        assert out is not None
        assert "supersecretvalue" not in out

    def test_nested_password_in_object_is_redacted(self) -> None:
        out = scrub_logs('{"credentials": {"password": "hunter2"}}')
        assert out is not None
        assert "hunter2" not in out

    def test_escaped_quote_does_not_end_the_secret(self) -> None:
        out = scrub_logs('{"password": "prefix\\"SECRET_TAIL"}')
        assert out is not None
        assert "SECRET_TAIL" not in out

    def test_url_userinfo_is_redacted(self) -> None:
        out = scrub_logs("https://aws:tok123@domain.d.codeartifact.example/maven/x")
        assert out is not None
        assert "tok123" not in out
        assert "@domain.d.codeartifact" in out

    def test_github_fine_grained_pat(self) -> None:
        token = "github_pat_" + "A" * 30
        out = scrub_logs(f"using {token}")
        assert out is not None
        assert token not in out

    def test_bearer_after_key_is_redacted(self) -> None:
        out = scrub_logs("token=Bearer abc123")
        assert out is not None
        assert "abc123" not in out

    def test_pem_after_key_is_redacted(self) -> None:
        out = scrub_logs(f"private_key={PEM}")
        assert out is not None
        assert "MIIEowIBAAKCAQEA" not in out

    def test_scalar_array_under_secret_key_is_redacted(self) -> None:
        out = scrub_logs('{"credentials": ["secret-one", "secret-two"], "n": 1}')
        assert out is not None
        assert "secret-one" not in out
        assert "secret-two" not in out
        assert '"n": 1' in out

    def test_array_of_objects_redacts_nested_secret_keys(self) -> None:
        out = scrub_logs('{"credentials": [{"password": "hunter2"}], "n": 1}')
        assert out is not None
        assert "hunter2" not in out
        assert '"n": 1' in out

    def test_key_value_separator_does_not_cross_lines(self) -> None:
        lines = ["Loading credentials:", "Found 3 profiles"]
        assert scrub_lines(lines) == lines

    def test_aws_sts_secret_access_key_field(self) -> None:
        out = scrub_logs('{"Credentials": {"SecretAccessKey": "example-secret"}}')
        assert out is not None
        assert "example-secret" not in out

    def test_temporary_asia_access_key_id(self) -> None:
        out = scrub_logs("key ASIAABCDEFGHIJKLMNOP in use")
        assert out is not None
        assert "ASIAABCDEFGHIJKLMNOP" not in out

    def test_truncated_quoted_secret_is_redacted_to_end(self) -> None:
        out = scrub_logs('{"password": "prefix SECRET_TAIL')
        assert out is not None
        assert "SECRET_TAIL" not in out
        assert "prefix" not in out

    def test_plain_prose_with_basic_and_bearer_is_kept(self) -> None:
        text = "Running basic validation checks; the bearer of results is fine"
        assert scrub_logs(text) == text

    def test_authorization_header_bearer_is_redacted(self) -> None:
        out = scrub_logs("Authorization: Bearer abc123def456")
        assert out is not None
        assert "abc123def456" not in out

    def test_bare_bearer_token_is_redacted(self) -> None:
        # #214: no key precedes the credential.
        out = scrub_logs("ERROR: Bearer eyJhbGciOiJIUzI1NiJ9.abc rejected")
        assert out is not None
        assert "eyJhbGciOiJIUzI1NiJ9.abc" not in out
        assert "Bearer [REDACTED]" in out
        assert out.endswith("rejected")

    def test_bare_bearer_lowercase_and_opaque_token(self) -> None:
        out = scrub_logs("call failed: bearer AbC123xYz987 rejected")
        assert out is not None
        assert "AbC123xYz987" not in out

    def test_bare_bearer_in_running_prose(self) -> None:
        out = scrub_logs("upstream said Bearer tok_visit-42 has expired")
        assert out is not None
        assert "tok_visit-42" not in out

    def test_truncated_value_with_trailing_backslash(self) -> None:
        out = scrub_logs('{"password": "abc\\')
        assert out is not None
        assert "abc" not in out

    def test_plain_authorization_header_is_redacted(self) -> None:
        out = scrub_logs("Authorization: sk-live-abc123456")
        assert out is not None
        assert "sk-live-abc123456" not in out

    def test_hyphenated_api_key_header_is_redacted(self) -> None:
        out = scrub_logs("api-key: abc123456789")
        assert out is not None
        assert "abc123456789" not in out

    def test_basic_authorization_is_redacted(self) -> None:
        out = scrub_logs("Authorization: Basic dXNlcjpwYXNz")
        assert out is not None
        assert "dXNlcjpwYXNz" not in out

    def test_secret_key_object_value_is_redacted(self) -> None:
        out = scrub_logs('{"credentials": {"value": "hunter2"}}')
        assert out is not None
        assert "hunter2" not in out

    def test_secret_key_nested_array_is_redacted(self) -> None:
        out = scrub_logs('{"credentials": [["secret-one"]]}')
        assert out is not None
        assert "secret-one" not in out

    def test_truncated_array_under_secret_key_is_redacted(self) -> None:
        out = scrub_logs('{"credentials": ["sensitive-value"')
        assert out is not None
        assert "sensitive-value" not in out

    def test_secret_key_container_redacts_any_depth(self) -> None:
        out = scrub_logs('{"credentials": {"a": {"b": {"c": "deep-secret"}}}}')
        assert out is not None
        assert "deep-secret" not in out
        assert out.endswith("}")

    def test_gh_oauth_and_refresh_tokens(self) -> None:
        for prefix in ("gho_", "ghu_", "ghr_"):
            token = prefix + "A" * 40
            out = scrub_logs(f"token {token} used")
            assert out is not None
            assert token not in out

    def test_container_scan_is_linear_on_truncated_input(self) -> None:
        import time

        text = '{"credentials": [' + '"x\\' * 20000
        start = time.perf_counter()
        scrub_logs(text)
        assert time.perf_counter() - start < 1.0
