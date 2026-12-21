"""Unit tests for S3 object and prefix utilities."""

import datetime
import io
import logging
from unittest.mock import MagicMock, patch

import botocore.exceptions
import pytest
import requests
import urllib3
from requests.adapters import HTTPAdapter

from overture_core.cloud.aws.object import (
    ConditionalWriteConflictError,
    ConditionalWriteUnsupportedError,
    CopyResult,
    DeletePrefixError,
    _build_retry_session,
    build_s3_uri,
    bucket_writable,
    copy_prefix,
    delete_object,
    delete_prefix,
    get_object_bytes,
    get_object_with_etag,
    iter_keys,
    list_common_prefixes,
    list_date_partitions,
    object_exists,
    object_last_modified,
    parse_s3_uri,
    prefix_exists,
    presigned_url,
    put_object,
    put_object_if_absent,
    put_object_if_unchanged,
    read_json_object,
    read_text_object,
    update_object,
    upload_directory,
    upload_fileobj,
    upload_from_url,
    write_marker,
)


class TestParseS3Uri:
    def test_splits_bucket_and_key(self):
        assert parse_s3_uri("s3://my-bucket/some/prefix/file.txt") == (
            "my-bucket",
            "some/prefix/file.txt",
        )

    def test_preserves_literal_query_and_fragment_characters(self):
        assert parse_s3_uri("s3://my-bucket/a?b/c#d/e?f") == (
            "my-bucket",
            "a?b/c#d/e?f",
        )

    def test_bucket_only(self):
        assert parse_s3_uri("s3://my-bucket") == ("my-bucket", "")

    def test_rejects_non_s3_uri(self):
        with pytest.raises(ValueError, match="Not an S3 URI"):
            parse_s3_uri("https://example.com/file.txt")

    def test_rejects_empty_bucket(self):
        with pytest.raises(ValueError, match="Not an S3 URI"):
            parse_s3_uri("s3:///key")


class TestBuildS3Uri:
    def test_builds_uri(self):
        assert build_s3_uri("my-bucket", "some/prefix/file.txt") == (
            "s3://my-bucket/some/prefix/file.txt"
        )

    def test_strips_leading_slash_from_key(self):
        assert build_s3_uri("my-bucket", "/file.txt") == "s3://my-bucket/file.txt"

    def test_omits_trailing_slash_for_empty_key(self):
        assert build_s3_uri("my-bucket", "") == "s3://my-bucket"

    def test_round_trips_with_parse(self):
        uri = "s3://my-bucket/some/prefix/file.txt"
        bucket, key = parse_s3_uri(uri)
        assert build_s3_uri(bucket, key) == uri

    def test_round_trips_bucket_only(self):
        uri = "s3://my-bucket"
        bucket, key = parse_s3_uri(uri)
        assert build_s3_uri(bucket, key) == uri


def _not_found_error(operation: str) -> botocore.exceptions.ClientError:
    return botocore.exceptions.ClientError(
        {"Error": {"Code": "404", "Message": "Not Found"}}, operation
    )


class TestObjectExists:
    def test_true_when_head_object_succeeds(self):
        s3 = MagicMock()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert object_exists("bucket", "key") is True

    def test_false_on_404(self):
        s3 = MagicMock()
        s3.head_object.side_effect = _not_found_error("HeadObject")
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert object_exists("bucket", "key") is False

    def test_reraises_other_client_errors(self):
        s3 = MagicMock()
        s3.head_object.side_effect = botocore.exceptions.ClientError(
            {"Error": {"Code": "403", "Message": "Forbidden"}}, "HeadObject"
        )
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            with pytest.raises(botocore.exceptions.ClientError):
                object_exists("bucket", "key")


class TestObjectLastModified:
    def test_returns_last_modified(self):
        stamp = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
        s3 = MagicMock()
        s3.head_object.return_value = {"LastModified": stamp}
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert object_last_modified("bucket", "key") == stamp
        s3.head_object.assert_called_once_with(Bucket="bucket", Key="key")

    def test_none_on_404(self):
        s3 = MagicMock()
        s3.head_object.side_effect = _not_found_error("HeadObject")
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert object_last_modified("bucket", "key") is None

    def test_reraises_other_client_errors(self):
        s3 = MagicMock()
        s3.head_object.side_effect = botocore.exceptions.ClientError(
            {"Error": {"Code": "403", "Message": "Forbidden"}}, "HeadObject"
        )
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            with pytest.raises(botocore.exceptions.ClientError):
                object_last_modified("bucket", "key")


class TestPrefixExists:
    def test_true_when_objects_present(self):
        s3 = MagicMock()
        s3.list_objects_v2.return_value = {"KeyCount": 1}
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert prefix_exists("bucket", "some/prefix") is True
        s3.list_objects_v2.assert_called_once_with(
            Bucket="bucket", Prefix="some/prefix", MaxKeys=1
        )

    def test_false_when_no_objects(self):
        s3 = MagicMock()
        s3.list_objects_v2.return_value = {"KeyCount": 0}
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert prefix_exists("bucket", "empty/prefix") is False

    def test_false_when_key_count_missing(self):
        s3 = MagicMock()
        s3.list_objects_v2.return_value = {}
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert prefix_exists("bucket", "empty/prefix") is False


class TestBucketWritable:
    def test_true_on_successful_put_and_delete(self):
        s3 = MagicMock()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert bucket_writable("bucket") is True
        put_key = s3.put_object.call_args.kwargs["Key"]
        assert put_key.startswith(".overture_core_write_test/")
        s3.put_object.assert_called_once_with(Bucket="bucket", Key=put_key, Body=b"")
        s3.delete_object.assert_called_once_with(Bucket="bucket", Key=put_key)

    def test_default_key_is_unique_per_call(self):
        s3 = MagicMock()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            bucket_writable("bucket")
            bucket_writable("bucket")
        first_key = s3.put_object.call_args_list[0].kwargs["Key"]
        second_key = s3.put_object.call_args_list[1].kwargs["Key"]
        assert first_key != second_key

    def test_uses_custom_test_key(self):
        s3 = MagicMock()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            bucket_writable("bucket", test_key="custom/probe")
        s3.put_object.assert_called_once_with(
            Bucket="bucket", Key="custom/probe", Body=b""
        )

    def test_false_on_put_access_denied(self):
        s3 = MagicMock()
        s3.put_object.side_effect = botocore.exceptions.ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "Denied"}}, "PutObject"
        )
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert bucket_writable("bucket") is False
        s3.delete_object.assert_not_called()

    def test_false_on_delete_access_denied_but_cleans_up_via_finally(self):
        s3 = MagicMock()
        s3.delete_object.side_effect = botocore.exceptions.ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "Denied"}}, "DeleteObject"
        )
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert bucket_writable("bucket") is False
        # First delete attempt (in the try) raised; finally retries cleanup once.
        assert s3.delete_object.call_count == 2

    def test_finally_swallows_cleanup_failure(self):
        s3 = MagicMock()
        s3.delete_object.side_effect = botocore.exceptions.ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "Denied"}}, "DeleteObject"
        )
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            # Should not raise even though every delete_object call fails.
            assert bucket_writable("bucket") is False


class TestDeleteObject:
    def test_calls_delete_object(self):
        s3 = MagicMock()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert delete_object("bucket", "key") is None
        s3.delete_object.assert_called_once_with(Bucket="bucket", Key="key")
        # No pre-check: DeleteObject is idempotent, so a missing key costs
        # exactly one API call, not a head_object round trip first.
        s3.head_object.assert_not_called()


class TestWriteMarker:
    def test_writes_empty_object(self):
        s3 = MagicMock()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            write_marker("bucket", "path/_SUCCESS")
        s3.put_object.assert_called_once_with(
            Bucket="bucket", Key="path/_SUCCESS", Body=b""
        )


class TestGetObjectBytes:
    def test_returns_body_bytes(self):
        s3 = MagicMock()
        s3.get_object.return_value = {"Body": MagicMock(read=lambda: b"contents")}
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert get_object_bytes("bucket", "key") == b"contents"
        s3.get_object.assert_called_once_with(Bucket="bucket", Key="key")

    def test_none_on_missing_key(self):
        s3 = MagicMock()
        s3.get_object.side_effect = _not_found_error("GetObject")
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert get_object_bytes("bucket", "missing") is None

    def test_reraises_other_client_errors(self):
        s3 = MagicMock()
        s3.get_object.side_effect = botocore.exceptions.ClientError(
            {"Error": {"Code": "403", "Message": "Forbidden"}}, "GetObject"
        )
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            with pytest.raises(botocore.exceptions.ClientError):
                get_object_bytes("bucket", "key")


class TestReadJsonAndText:
    def test_read_json_object_parses_body(self):
        s3 = MagicMock()
        s3.get_object.return_value = {"Body": MagicMock(read=lambda: b'{"a": 1}')}
        assert read_json_object("s3://bucket/key.json", client=s3) == {"a": 1}
        s3.get_object.assert_called_once_with(Bucket="bucket", Key="key.json")

    def test_read_json_object_raises_on_missing_key(self):
        s3 = MagicMock()
        s3.get_object.side_effect = _not_found_error("GetObject")
        with pytest.raises(botocore.exceptions.ClientError):
            read_json_object("s3://bucket/missing.json", client=s3)

    def test_read_text_object_decodes_body(self):
        s3 = MagicMock()
        s3.get_object.return_value = {"Body": MagicMock(read=lambda: b"hello")}
        assert read_text_object("s3://bucket/key.txt", client=s3) == "hello"

    def test_read_text_object_none_on_failure(self):
        s3 = MagicMock()
        s3.get_object.side_effect = _not_found_error("GetObject")
        assert read_text_object("s3://bucket/missing.txt", client=s3) is None


class TestPutObject:
    def test_writes_body_without_content_type(self):
        s3 = MagicMock()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            put_object("bucket", "key", b"contents")
        s3.put_object.assert_called_once_with(
            Bucket="bucket", Key="key", Body=b"contents"
        )

    def test_writes_body_with_content_type(self):
        s3 = MagicMock()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            put_object("bucket", "key", b"{}", content_type="application/json")
        s3.put_object.assert_called_once_with(
            Bucket="bucket",
            Key="key",
            Body=b"{}",
            ContentType="application/json",
        )

    def test_writes_body_with_cache_control(self):
        s3 = MagicMock()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            put_object("bucket", "key", b"{}", cache_control="max-age=300")
        s3.put_object.assert_called_once_with(
            Bucket="bucket", Key="key", Body=b"{}", CacheControl="max-age=300"
        )

    def test_headers_round_trip_on_s3(self, moto_s3):
        moto_s3.create_bucket(Bucket="bucket")
        put_object(
            "bucket",
            "index.json",
            b"{}",
            "application/json",
            cache_control="max-age=300",
            client=moto_s3,
        )
        put_object("bucket", "plain", b"x", client=moto_s3)

        head = moto_s3.head_object(Bucket="bucket", Key="index.json")
        assert head["ContentType"] == "application/json"
        assert head["CacheControl"] == "max-age=300"
        assert "CacheControl" not in moto_s3.head_object(Bucket="bucket", Key="plain")
        assert get_object_bytes("bucket", "index.json", client=moto_s3) == b"{}"


def _conflict_error(code="PreconditionFailed"):
    return botocore.exceptions.ClientError(
        {"Error": {"Code": code, "Message": "conflict"}}, "PutObject"
    )


def _s3_with_conditional_support(supported=True):
    s3 = MagicMock()
    members = {"IfMatch": object()} if supported else {}
    s3.meta.service_model.operation_model.return_value.input_shape.members = members
    return s3


class TestGetObjectWithEtag:
    def test_returns_body_and_etag(self):
        s3 = MagicMock()
        s3.get_object.return_value = {
            "Body": MagicMock(read=lambda: b"x"),
            "ETag": '"abc"',
        }
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert get_object_with_etag("b", "k") == (b"x", '"abc"')

    def test_missing_returns_none_pair(self):
        s3 = MagicMock()
        s3.get_object.side_effect = _not_found_error("GetObject")
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert get_object_with_etag("b", "k") == (None, None)

    def test_reraises_other_errors(self):
        s3 = MagicMock()
        s3.get_object.side_effect = botocore.exceptions.ClientError(
            {"Error": {"Code": "403", "Message": "Forbidden"}}, "GetObject"
        )
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            with pytest.raises(botocore.exceptions.ClientError):
                get_object_with_etag("b", "k")


class TestPutObjectIfUnchanged:
    def test_if_match_with_etag(self):
        s3 = _s3_with_conditional_support()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert put_object_if_unchanged("b", "k", b"x", '"e"', "text/plain")
        s3.put_object.assert_called_once_with(
            Bucket="b", Key="k", Body=b"x", IfMatch='"e"', ContentType="text/plain"
        )

    def test_if_none_match_when_no_etag(self):
        s3 = _s3_with_conditional_support()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert put_object_if_unchanged("b", "k", b"x", None)
        s3.put_object.assert_called_once_with(
            Bucket="b", Key="k", Body=b"x", IfNoneMatch="*"
        )

    @pytest.mark.parametrize(
        "code", ["PreconditionFailed", "412", "ConditionalRequestConflict", "409"]
    )
    @pytest.mark.parametrize("etag", ['"e"', None])
    def test_conflict_returns_false(self, code, etag):
        s3 = _s3_with_conditional_support()
        s3.put_object.side_effect = _conflict_error(code)
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert put_object_if_unchanged("b", "k", b"x", etag) is False

    @pytest.mark.parametrize("code", ["404", "NoSuchKey"])
    def test_deleted_since_read_returns_false(self, code):
        s3 = _s3_with_conditional_support()
        s3.put_object.side_effect = _conflict_error(code)
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert put_object_if_unchanged("b", "k", b"x", '"e"') is False

    def test_missing_on_create_only_write_is_reraised(self):
        s3 = _s3_with_conditional_support()
        s3.put_object.side_effect = _conflict_error("NoSuchBucket")
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            with pytest.raises(botocore.exceptions.ClientError):
                put_object_if_unchanged("b", "k", b"x", None)

    def test_reraises_other_client_errors(self):
        s3 = _s3_with_conditional_support()
        s3.put_object.side_effect = _conflict_error("AccessDenied")
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            with pytest.raises(botocore.exceptions.ClientError):
                put_object_if_unchanged("b", "k", b"x", '"e"')

    def test_old_boto3_raises_clear_error(self):
        s3 = _s3_with_conditional_support(supported=False)
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            with pytest.raises(ConditionalWriteUnsupportedError, match="IfMatch"):
                put_object_if_unchanged("b", "k", b"x", '"e"')
        s3.put_object.assert_not_called()


class TestPutObjectIfAbsent:
    def test_creates_with_if_none_match(self):
        s3 = _s3_with_conditional_support()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert put_object_if_absent("b", "k", b"x")
        s3.put_object.assert_called_once_with(
            Bucket="b", Key="k", Body=b"x", IfNoneMatch="*"
        )

    def test_false_when_object_exists(self):
        s3 = _s3_with_conditional_support()
        s3.put_object.side_effect = _conflict_error()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert put_object_if_absent("b", "k", b"x") is False


class TestUpdateObject:
    def test_reapplies_fn_after_concurrent_write(self):
        calls = []

        def fn(body):
            calls.append(body)
            return (body or b"") + b"+"

        reads = [(b"a", '"1"'), (b"ab", '"2"')]
        with (
            patch(
                "overture_core.cloud.aws.object.get_object_with_etag",
                side_effect=reads,
            ),
            patch(
                "overture_core.cloud.aws.object.put_object_if_unchanged",
                side_effect=[False, True],
            ) as put,
            patch("overture_core.cloud.aws.object.time.sleep"),
        ):
            assert update_object("b", "k", fn) == b"ab+"
        assert calls == [b"a", b"ab"]
        assert put.call_count == 2

    def test_gives_up_after_max_attempts(self):
        with (
            patch(
                "overture_core.cloud.aws.object.get_object_with_etag",
                return_value=(None, None),
            ),
            patch(
                "overture_core.cloud.aws.object.put_object_if_unchanged",
                return_value=False,
            ) as put,
            patch("overture_core.cloud.aws.object.time.sleep"),
        ):
            with pytest.raises(ConditionalWriteConflictError):
                update_object("b", "k", lambda body: b"x", max_attempts=3)
        assert put.call_count == 3


class TestPresignedUrl:
    def test_signs_get_object(self):
        s3 = MagicMock()
        s3.generate_presigned_url.return_value = "https://signed"
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            assert presigned_url("bucket", "a/b.json") == "https://signed"
        s3.generate_presigned_url.assert_called_once_with(
            "get_object",
            Params={"Bucket": "bucket", "Key": "a/b.json"},
            ExpiresIn=3600,
        )

    def test_custom_expiry(self):
        s3 = MagicMock()
        presigned_url("bucket", "key", expires_in=60, client=s3)
        assert s3.generate_presigned_url.call_args.kwargs["ExpiresIn"] == 60


class TestCopyPrefix:
    def test_copies_all_objects_under_prefix(self):
        s3 = MagicMock()
        s3.get_paginator.return_value.paginate.return_value = [
            {
                "Contents": [
                    {"Key": "src/a.parquet", "Size": 100},
                    {"Key": "src/nested/b.parquet", "Size": 200},
                    {"Key": "src/dir-marker/", "Size": 0},
                ]
            }
        ]
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            result = copy_prefix("source-bucket", "src", "dest-bucket", "dst")

        assert result == CopyResult(files_copied=2, total_bytes=300)
        assert s3.copy.call_count == 2
        s3.copy.assert_any_call(
            CopySource={"Bucket": "source-bucket", "Key": "src/a.parquet"},
            Bucket="dest-bucket",
            Key="dst/a.parquet",
            Config=s3.copy.call_args_list[0].kwargs["Config"],
        )

    def test_no_objects_returns_zero_result(self):
        s3 = MagicMock()
        s3.get_paginator.return_value.paginate.return_value = [{}]
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            result = copy_prefix("source-bucket", "src", "dest-bucket", "dst")
        assert result == CopyResult(files_copied=0, total_bytes=0)

    def test_empty_prefixes_copy_whole_bucket(self):
        s3 = MagicMock()
        s3.get_paginator.return_value.paginate.return_value = [
            {"Contents": [{"Key": "a.parquet", "Size": 100}]}
        ]
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            result = copy_prefix("source-bucket", "", "dest-bucket", "")

        assert result == CopyResult(files_copied=1, total_bytes=100)
        s3.get_paginator.return_value.paginate.assert_called_once_with(
            Bucket="source-bucket", Prefix=""
        )
        s3.copy.assert_called_once_with(
            CopySource={"Bucket": "source-bucket", "Key": "a.parquet"},
            Bucket="dest-bucket",
            Key="a.parquet",
            Config=s3.copy.call_args.kwargs["Config"],
        )


class TestCopyPrefixClearDestination:
    @staticmethod
    def _s3(listings):
        s3 = MagicMock()
        s3.get_paginator.return_value.paginate.side_effect = listings
        return s3

    def test_deletes_destination_before_copying(self):
        s3 = self._s3(
            [
                [{"Contents": [{"Key": "dst/old.parquet"}]}],
                [{"Contents": [{"Key": "src/new.parquet", "Size": 5}]}],
            ]
        )
        calls = []
        s3.delete_objects.side_effect = lambda **kw: calls.append("delete") or {}
        s3.copy.side_effect = lambda **kw: calls.append("copy")
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            result = copy_prefix("b", "src", "b", "dst", clear_destination=True)

        assert calls == ["delete", "copy"]
        assert result == CopyResult(files_copied=1, total_bytes=5)
        s3.delete_objects.assert_called_once_with(
            Bucket="b", Delete={"Objects": [{"Key": "dst/old.parquet"}], "Quiet": True}
        )

    def test_sibling_prefix_is_not_listed_for_deletion(self):
        s3 = self._s3([[{}], [{}]])
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            copy_prefix("b", "src", "b", "type=division", clear_destination=True)
        first = s3.get_paginator.return_value.paginate.call_args_list[0]
        assert first.kwargs == {"Bucket": "b", "Prefix": "type=division/"}

    def test_default_does_not_delete(self):
        s3 = self._s3([[{}]])
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            copy_prefix("b", "src", "b", "dst")
        s3.delete_objects.assert_not_called()

    @pytest.mark.parametrize(
        ("src", "dst"),
        [("a/b", "a/b"), ("a/b/", "/a/b"), ("a", "a/b"), ("a/b", "a"), ("", "a")],
    )
    def test_overlapping_prefixes_raise_without_deleting(self, src, dst):
        s3 = MagicMock()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            with pytest.raises(ValueError, match="overlap"):
                copy_prefix("b", src, "b", dst, clear_destination=True)
        s3.delete_objects.assert_not_called()
        s3.copy.assert_not_called()

    def test_same_prefix_in_different_buckets_is_allowed(self):
        s3 = self._s3([[{}], [{}]])
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            copy_prefix("a", "p", "b", "p", clear_destination=True)

    def test_invalid_config_raises_before_deleting(self):
        s3 = MagicMock()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            with pytest.raises(ValueError):
                copy_prefix(
                    "a", "p", "b", "q", clear_destination=True, max_concurrency=0
                )
        s3.delete_objects.assert_not_called()

    def test_empty_destination_raises(self):
        s3 = MagicMock()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            with pytest.raises(ValueError):
                copy_prefix("a", "p", "b", "", clear_destination=True)
        s3.copy.assert_not_called()


class TestDeletePrefix:
    def test_deletes_all_objects_under_prefix(self):
        s3 = MagicMock()
        s3.get_paginator.return_value.paginate.return_value = [
            {"Contents": [{"Key": "src/a.parquet"}, {"Key": "src/b.parquet"}]}
        ]
        s3.delete_objects.return_value = {}
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            deleted = delete_prefix("bucket", "/src/")

        assert deleted == 2
        s3.get_paginator.return_value.paginate.assert_called_once_with(
            Bucket="bucket", Prefix="src/"
        )
        s3.delete_objects.assert_called_once_with(
            Bucket="bucket",
            Delete={
                "Objects": [{"Key": "src/a.parquet"}, {"Key": "src/b.parquet"}],
                "Quiet": True,
            },
        )

    def test_no_objects_skips_delete_call(self):
        s3 = MagicMock()
        s3.get_paginator.return_value.paginate.return_value = [{}]
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            deleted = delete_prefix("bucket", "src")
        assert deleted == 0
        s3.delete_objects.assert_not_called()

    @pytest.mark.parametrize("prefix", ["", "/", "//"])
    def test_empty_prefix_is_refused(self, prefix):
        s3 = MagicMock()
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            with pytest.raises(ValueError, match="whole bucket"):
                delete_prefix("bucket", prefix)
        s3.get_paginator.assert_not_called()
        s3.delete_objects.assert_not_called()

    def test_per_key_errors_raise_and_stop(self):
        s3 = MagicMock()
        s3.get_paginator.return_value.paginate.return_value = [
            {"Contents": [{"Key": "src/a"}, {"Key": "src/b"}]},
            {"Contents": [{"Key": "src/c"}, {"Key": "src/d"}]},
            {"Contents": [{"Key": "src/e"}]},
        ]
        s3.delete_objects.side_effect = [
            {},
            {"Errors": [{"Key": "src/d", "Code": "AccessDenied", "Message": "no"}]},
        ]
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            with pytest.raises(DeletePrefixError, match="src/d: AccessDenied") as info:
                delete_prefix("bucket", "src")

        assert info.value.deleted == 3
        assert info.value.errors == [
            {"Key": "src/d", "Code": "AccessDenied", "Message": "no"}
        ]
        assert s3.delete_objects.call_count == 2


class TestIterKeys:
    def test_yields_keys_across_pages(self):
        s3 = MagicMock()
        s3.get_paginator.return_value.paginate.return_value = [
            {"Contents": [{"Key": "root/a"}, {"Key": "root/b/c"}]},
            {},
            {"Contents": [{"Key": "root/d"}]},
        ]
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            keys = list(iter_keys("bucket", "root/"))

        assert keys == ["root/a", "root/b/c", "root/d"]
        s3.get_paginator.assert_called_once_with("list_objects_v2")
        s3.get_paginator.return_value.paginate.assert_called_once_with(
            Bucket="bucket", Prefix="root/"
        )


class TestListCommonPrefixes:
    def test_returns_immediate_segment_names(self):
        s3 = MagicMock()
        s3.get_paginator.return_value.paginate.return_value = [
            {
                "CommonPrefixes": [
                    {"Prefix": "root/version=1/"},
                    {"Prefix": "root/version=2/"},
                ]
            }
        ]
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            names = list_common_prefixes("bucket", "root/")

        assert names == ["version=1", "version=2"]
        s3.get_paginator.return_value.paginate.assert_called_once_with(
            Bucket="bucket", Prefix="root/", Delimiter="/"
        )

    def test_paginates_across_pages(self):
        s3 = MagicMock()
        s3.get_paginator.return_value.paginate.return_value = [
            {"CommonPrefixes": [{"Prefix": "root/a/"}]},
            {"CommonPrefixes": [{"Prefix": "root/b/"}]},
        ]
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            names = list_common_prefixes("bucket", "root/")

        assert names == ["a", "b"]

    def test_empty_prefix_returns_no_matches(self):
        s3 = MagicMock()
        s3.get_paginator.return_value.paginate.return_value = [{}]
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            names = list_common_prefixes("bucket", "empty/")
        assert names == []

    def test_skips_folder_placeholder(self):
        s3 = MagicMock()
        s3.get_paginator.return_value.paginate.return_value = [
            {
                "CommonPrefixes": [
                    {"Prefix": "root/$folder$/"},
                    {"Prefix": "root/real/"},
                ]
            }
        ]
        with patch("overture_core.cloud.aws.object.boto3.client", return_value=s3):
            names = list_common_prefixes("bucket", "root/")
        assert names == ["real"]


class TestListDatePartitions:
    @pytest.fixture()
    def s3(self, moto_s3):
        moto_s3.create_bucket(Bucket="bucket")
        for key in [
            "root/ds=2024-01-01/success",
            "root/ds=2024-03-01/data/part-0.parquet",
            "root/ds=2024-02-01/success",
            "root/version=2024-02-01/success",
            "root/version=2024-04-01/success",
            "root/ds=latest/success",
            "root/ds=2024-1-5/success",
            "root/ds=2024-01-01T00:00/success",
            "root/dt=2024-05-01/success",
            "root/2024-06-01/success",
            "root/index.json",
            "root/nested/ds=2024-07-01/success",
            "other/ds=2024-08-01/success",
        ]:
            moto_s3.put_object(Bucket="bucket", Key=key, Body=b"")
        return moto_s3

    def test_defaults_to_ds_newest_first(self, s3):
        assert list_date_partitions("bucket", "root/", client=s3) == [
            "2024-03-01",
            "2024-02-01",
            "2024-01-01",
        ]

    def test_merges_and_deduplicates_keys(self, s3):
        assert list_date_partitions(
            "bucket", "root/", keys=("version", "ds"), client=s3
        ) == ["2024-04-01", "2024-03-01", "2024-02-01", "2024-01-01"]

    def test_only_the_given_keys(self, s3):
        assert list_date_partitions(
            "bucket", "root/", keys=("version",), client=s3
        ) == ["2024-04-01", "2024-02-01"]

    @pytest.mark.parametrize("keys", ["ds", ["ds"], {"ds"}])
    def test_accepts_one_key_name_or_any_iterable(self, s3, keys):
        s3.put_object(Bucket="bucket", Key="root/d=2024-09-01/x", Body=b"")
        s3.put_object(Bucket="bucket", Key="root/=2024-09-02/x", Body=b"")
        assert list_date_partitions("bucket", "root/", keys=keys, client=s3) == [
            "2024-03-01",
            "2024-02-01",
            "2024-01-01",
        ]

    @pytest.mark.parametrize("prefix", ["root", "root/", "root//", "/root", "/root/"])
    def test_prefix_is_a_directory(self, s3, prefix):
        assert list_date_partitions("bucket", prefix, client=s3)[0] == "2024-03-01"

    def test_bucket_root(self, moto_s3):
        moto_s3.create_bucket(Bucket="bucket")
        moto_s3.put_object(Bucket="bucket", Key="ds=2024-01-01/success", Body=b"")
        assert list_date_partitions("bucket", "", client=moto_s3) == ["2024-01-01"]
        assert list_date_partitions("bucket", "/", client=moto_s3) == ["2024-01-01"]

    def test_skips_impossible_dates(self, s3):
        for value in ["2024-99-99", "2024-02-30", "2023-02-29", "2024-02-29"]:
            s3.put_object(Bucket="bucket", Key=f"dates/ds={value}/x", Body=b"")
        assert list_date_partitions("bucket", "dates/", client=s3) == ["2024-02-29"]

    def test_empty_when_nothing_matches(self, s3):
        assert list_date_partitions("bucket", "missing/", client=s3) == []
        assert list_date_partitions("bucket", "root/", keys=(), client=s3) == []


class TestUploadDirectory:
    @pytest.fixture()
    def s3_client(self):
        mock_client = MagicMock()
        with patch(
            "overture_core.cloud.aws.object.boto3.client", return_value=mock_client
        ):
            yield mock_client

    def test_uploads_all_files(self, tmp_path, s3_client):
        (tmp_path / "sub").mkdir()
        (tmp_path / "a.txt").write_text("a")
        (tmp_path / "sub" / "b.txt").write_text("b")

        result = upload_directory(str(tmp_path), "my-bucket", prefix="prefix")

        assert sorted(result) == [
            "s3://my-bucket/prefix/a.txt",
            "s3://my-bucket/prefix/sub/b.txt",
        ]
        assert s3_client.upload_file.call_count == 2

    def test_raises_on_failure(self, tmp_path, s3_client):
        (tmp_path / "a.txt").write_text("a")
        s3_client.upload_file.side_effect = RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            upload_directory(str(tmp_path), "my-bucket")

    def test_raises_on_missing_directory(self, tmp_path, s3_client):
        missing = tmp_path / "does-not-exist"

        with pytest.raises(NotADirectoryError, match="Not a directory"):
            upload_directory(str(missing), "my-bucket")
        s3_client.upload_file.assert_not_called()


def _stream_response(payload: bytes, status_code: int = 200) -> MagicMock:
    resp = MagicMock(status_code=status_code, raw=io.BytesIO(payload))
    if status_code >= 400:
        resp.raise_for_status.side_effect = requests.HTTPError(
            f"{status_code}", response=resp
        )
    resp.__enter__.return_value = resp
    resp.__exit__.return_value = False
    return resp


class TestUploadFileobjAndUrl:
    def test_upload_fileobj_streams_with_headers(self, moto_s3):
        moto_s3.create_bucket(Bucket="bucket")
        upload_fileobj(
            "bucket",
            "data.tar.gz",
            io.BytesIO(b"bytes"),
            content_type="application/gzip",
            cache_control="max-age=60",
            client=moto_s3,
        )
        head = moto_s3.head_object(Bucket="bucket", Key="data.tar.gz")
        assert head["ContentType"] == "application/gzip"
        assert head["CacheControl"] == "max-age=60"
        assert get_object_bytes("bucket", "data.tar.gz", client=moto_s3) == b"bytes"

    def test_retry_session_mounts_urllib3_retry_adapter(self):
        with _build_retry_session(max_attempts=4) as session:
            for scheme in ("https://", "http://"):
                adapter = session.get_adapter(f"{scheme}example.com")
                assert isinstance(adapter, HTTPAdapter)
                retry = adapter.max_retries
                assert retry.total == 3
                assert retry.backoff_factor == 1
                assert retry.respect_retry_after_header is True
                assert retry.raise_on_status is False
                assert retry.status_forcelist == frozenset({429, 500, 502, 503, 504})
                if hasattr(retry, "backoff_jitter"):
                    assert retry.backoff_jitter == 0.5

    def test_upload_from_url_retries_midstream_and_short_responses(
        self, moto_s3, caplog
    ):
        class _DroppingStream(io.RawIOBase):
            def readable(self) -> bool:
                return True

            def read(self, size: int = -1) -> bytes:
                raise urllib3.exceptions.ProtocolError("drop")

        moto_s3.create_bucket(Bucket="bucket")
        broken_stream = _stream_response(b"")
        broken_stream.raw = _DroppingStream()
        truncated_stream = _stream_response(b"")
        truncated_stream.raw = urllib3.HTTPResponse(
            body=io.BytesIO(b"short"),
            headers={"Content-Length": "100"},
            preload_content=False,
            enforce_content_length=False,
        )
        responses = [broken_stream, truncated_stream, _stream_response(b"jar-body")]
        with (
            caplog.at_level(logging.WARNING),
            patch.object(requests.Session, "get", side_effect=responses) as mock_get,
            patch("overture_core.cloud.aws.object.time.sleep") as mock_sleep,
        ):
            upload_from_url(
                "https://aws:s3cr3t@example.com/a.jar",
                "bucket",
                "a.jar",
                auth=("aws", "tok"),
                max_attempts=3,
                client=moto_s3,
            )

        assert mock_get.call_count == 3
        assert mock_sleep.call_count == 2
        assert 1.0 <= mock_sleep.call_args_list[0].args[0] <= 1.5
        assert 2.0 <= mock_sleep.call_args_list[1].args[0] <= 2.5
        assert "s3cr3t" not in caplog.text
        assert get_object_bytes("bucket", "a.jar", client=moto_s3) == b"jar-body"

    def test_upload_from_url_raises_when_midstream_retries_exhausted(self, moto_s3):
        moto_s3.create_bucket(Bucket="bucket")
        truncated = _stream_response(b"")
        truncated.raw = urllib3.HTTPResponse(
            body=io.BytesIO(b"short"),
            headers={"Content-Length": "100"},
            preload_content=False,
            enforce_content_length=False,
        )
        with (
            patch.object(requests.Session, "get", return_value=truncated),
            pytest.raises(urllib3.exceptions.ProtocolError),
        ):
            upload_from_url(
                "https://example.com/a.jar",
                "bucket",
                "a.jar",
                max_attempts=1,
                client=moto_s3,
            )

    def test_upload_from_url_does_not_retry_permanent_errors(self):
        s3 = MagicMock()
        with (
            patch.object(
                requests.Session,
                "get",
                return_value=_stream_response(b"", status_code=404),
            ) as mock_get,
            patch("overture_core.cloud.aws.object.time.sleep") as mock_sleep,
        ):
            with pytest.raises(requests.HTTPError):
                upload_from_url("https://example.com/missing", "bucket", "k", client=s3)

        assert mock_get.call_count == 1
        mock_sleep.assert_not_called()

    @pytest.mark.parametrize("max_attempts", [0, -1])
    def test_upload_from_url_rejects_non_positive_max_attempts(self, max_attempts):
        with (
            patch("overture_core.cloud.aws.object.boto3.client") as mock_boto,
            patch.object(requests.Session, "get") as mock_get,
        ):
            with pytest.raises(ValueError, match="max_attempts must be at least 1"):
                upload_from_url(
                    "https://example.com/a.jar",
                    "bucket",
                    "a.jar",
                    max_attempts=max_attempts,
                )

        mock_boto.assert_not_called()
        mock_get.assert_not_called()


class TestExplicitClient:
    """A caller-supplied client is used instead of creating a new one."""

    @pytest.mark.parametrize(
        "call",
        [
            lambda c: object_exists("bucket", "key", client=c),
            lambda c: object_last_modified("bucket", "key", client=c),
            lambda c: prefix_exists("bucket", "prefix/", client=c),
            lambda c: list(iter_keys("bucket", "prefix/", client=c)),
            lambda c: list_common_prefixes("bucket", "prefix/", client=c),
            lambda c: list_date_partitions("bucket", "prefix/", client=c),
            lambda c: delete_object("bucket", "key", client=c),
            lambda c: write_marker("bucket", "key", client=c),
            lambda c: get_object_bytes("bucket", "key", client=c),
            lambda c: put_object("bucket", "key", b"x", client=c),
            lambda c: upload_fileobj("bucket", "key", io.BytesIO(b"x"), client=c),
            lambda c: presigned_url("bucket", "key", client=c),
            lambda c: delete_prefix("bucket", "prefix", client=c),
        ],
        ids=[
            "object_exists",
            "object_last_modified",
            "prefix_exists",
            "iter_keys",
            "list_common_prefixes",
            "list_date_partitions",
            "delete_object",
            "write_marker",
            "get_object_bytes",
            "put_object",
            "upload_fileobj",
            "presigned_url",
            "delete_prefix",
        ],
    )
    def test_uses_given_client(self, call):
        s3 = MagicMock()
        s3.head_object.return_value = {"LastModified": None}
        s3.list_objects_v2.return_value = {"KeyCount": 0}
        s3.get_paginator.return_value.paginate.return_value = [
            {"Contents": [{"Key": "prefix/a"}]}
        ]
        s3.delete_objects.return_value = {}
        with patch("overture_core.cloud.aws.object.boto3.client") as factory:
            call(s3)
        factory.assert_not_called()
        assert s3.method_calls
