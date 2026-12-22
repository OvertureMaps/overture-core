"""HTTP/PyPI package downloaders.

The CodeArtifact auth token is passed to pip via the ``PIP_INDEX_URL``
environment variable rather than an ``--index-url`` argument, so it never
appears in process arguments or subprocess error messages.
"""

import logging
import os
import subprocess
import sys
from urllib.parse import urlparse

import requests

from overture_core.cloud.aws.codeartifact import CodeArtifactPyPiClient
from overture_core.urls import mask_url_credentials


class HttpDownloader:
    """Download files over HTTP into a directory, creating it if needed."""

    def __init__(self, output_dir: str) -> None:
        self.output_dir = output_dir
        os.makedirs(output_dir, exist_ok=True)

    def download_urls(self, urls: list[str]) -> list[str]:
        """Download each non-blank URL in turn and return the saved paths."""
        return [self.download_url(url) for url in urls if url.strip() != ""]

    def download_url(self, url: str) -> str:
        """Download *url* to a file named after the last segment of its path.

        Returns:
            Path of the saved file.

        Raises:
            requests.RequestException: If the request fails or returns an error status.
        """
        response = requests.get(url, stream=True, timeout=300)
        response.raise_for_status()
        save_path = os.path.join(self.output_dir, os.path.basename(urlparse(url).path))
        with open(save_path, "wb") as fh:
            for chunk in response.iter_content(chunk_size=2**18):
                if chunk:
                    fh.write(chunk)
        return save_path


class PyPiDownloader:
    """Download wheels from a CodeArtifact PyPI repository into a directory."""

    def __init__(self, pypi_client: CodeArtifactPyPiClient, output_dir: str) -> None:
        self.client = pypi_client
        self.output_dir = output_dir
        os.makedirs(output_dir, exist_ok=True)

    def download_packages(self, packages: list[str], python_version: str) -> None:
        """Download *packages* and their dependencies with one ``pip download`` call.

        Only binary distributions are fetched, and pre-releases are allowed.
        An empty list does nothing.

        Args:
            packages: Pip requirement specifiers.
            python_version: Target Python version passed to pip.

        Raises:
            subprocess.CalledProcessError: If pip fails.
        """
        if not packages:
            return

        # Single pip call: ensures pip resolves a consistent dependency tree
        # (avoids duplicate/conflicting versions when transitive deps overlap
        # with explicitly requested packages).
        pip_command = [
            sys.executable,
            "-m",
            "pip",
            "download",
            "--python-version",
            python_version,
            "--only-binary",
            ":all:",
            # Required: many packages are published as PEP 440 pre-releases.
            "--pre",
            # We don't care if the package is incompatible with the local Airflow
            # python version; we only want to download it.
            "--ignore-requires-python",
            "--dest",
            self.output_dir,
            *packages,
        ]

        # The index URL embeds the CodeArtifact auth token. Pass it via the
        # environment (PIP_INDEX_URL) instead of an --index-url argument so
        # the token never appears in the process arguments, and therefore
        # cannot leak through any subprocess error message that echoes the
        # command line.
        pip_env = {**os.environ, "PIP_INDEX_URL": self.client.get_url()}

        try:
            subprocess.run(pip_command, env=pip_env, check=True, capture_output=True)
            logging.info("Successfully downloaded %s and dependencies.", packages)
        except subprocess.CalledProcessError as exc:
            # Mask credentials in case pip echoed the index URL into stderr.
            logging.error(
                "Error downloading pypi packages %s: %s",
                packages,
                mask_url_credentials(exc.stderr.decode(errors="replace")),
            )
            raise
