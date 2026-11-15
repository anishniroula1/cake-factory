import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()

DEFAULT_MATCH_THRESHOLD = 90
DEFAULT_HYBRID_SEARCH_PIPELINE = "sentence-hybrid-search-pipeline"
DEFAULT_HYBRID_CANDIDATE_SIZE = 1000
DEFAULT_BM25_MINIMUM_SHOULD_MATCH = "70%"


def _integer(name: str, default: int, minimum: int = 1) -> int:
    """Read a positive whole number from the environment."""

    raw_value = os.getenv(name, str(default)).strip()
    try:
        value = int(raw_value)
    except ValueError as error:
        raise ValueError(f"{name} must be a whole number") from error
    if value < minimum:
        raise ValueError(f"{name} must be at least {minimum}")
    return value


def _boolean(name: str, default: bool) -> bool:
    """Read a true or false environment setting."""

    raw_value = os.getenv(name, str(default)).strip().lower()
    if raw_value in {"true", "1", "yes"}:
        return True
    if raw_value in {"false", "0", "no"}:
        return False
    raise ValueError(f"{name} must be true or false")


@dataclass(frozen=True)
class Config:
    aws_region: str
    iam_access_role: str
    opensearch_host: str
    ivf_nprobes_enabled: bool
    ivf_nprobes: int
    occurrence_alias: str
    asylee_catalog_alias: str
    refugee_catalog_alias: str
    hybrid_search_pipeline: str
    hybrid_candidate_size: int
    hybrid_bm25_minimum_should_match: str

    @classmethod
    def from_environment(cls):
        """Build the application settings from environment variables."""

        config = cls(
            aws_region=os.getenv("AWS_REGION", "us-east-1").strip(),
            iam_access_role=os.getenv("IAM_ACCESS_ROLE", "").strip(),
            opensearch_host=os.getenv("OPENSEARCH_HOST", "").strip(),
            ivf_nprobes_enabled=_boolean(
                "OPENSEARCH_IVF_NPROBES_ENABLED",
                False,
            ),
            ivf_nprobes=_integer("OPENSEARCH_IVF_NPROBES", 64),
            occurrence_alias=os.getenv(
                "OPENSEARCH_OCCURRENCE_ALIAS",
                "sentence_occurrences",
            ).strip(),
            asylee_catalog_alias=os.getenv(
                "OPENSEARCH_ASYLEE_CATALOG_ALIAS",
                "sentence_semantic_catalog_asylee",
            ).strip(),
            refugee_catalog_alias=os.getenv(
                "OPENSEARCH_REFUGEE_CATALOG_ALIAS",
                "sentence_semantic_catalog_refugee",
            ).strip(),
            hybrid_search_pipeline=os.getenv(
                "OPENSEARCH_HYBRID_SEARCH_PIPELINE",
                DEFAULT_HYBRID_SEARCH_PIPELINE,
            ).strip(),
            hybrid_candidate_size=_integer(
                "OPENSEARCH_HYBRID_CANDIDATE_SIZE",
                DEFAULT_HYBRID_CANDIDATE_SIZE,
            ),
            hybrid_bm25_minimum_should_match=os.getenv(
                "OPENSEARCH_HYBRID_BM25_MINIMUM_SHOULD_MATCH",
                DEFAULT_BM25_MINIMUM_SHOULD_MATCH,
            ).strip(),
        )
        config.validate()
        return config

    def validate(self):
        """Stop early when settings would create an invalid application."""

        if not self.opensearch_host:
            raise ValueError("OPENSEARCH_HOST is required")
        aliases = {
            self.occurrence_alias,
            self.asylee_catalog_alias,
            self.refugee_catalog_alias,
        }
        if "" in aliases:
            raise ValueError("Every OpenSearch alias is required")
        if len(aliases) != 3:
            raise ValueError("Every OpenSearch alias must be different")
        if not self.hybrid_search_pipeline:
            raise ValueError("OPENSEARCH_HYBRID_SEARCH_PIPELINE is required")
        minimum_should_match = self.hybrid_bm25_minimum_should_match
        if not minimum_should_match.endswith("%"):
            raise ValueError(
                "OPENSEARCH_HYBRID_BM25_MINIMUM_SHOULD_MATCH must be a percentage"
            )
        try:
            percentage = int(minimum_should_match.removesuffix("%"))
        except ValueError as error:
            raise ValueError(
                "OPENSEARCH_HYBRID_BM25_MINIMUM_SHOULD_MATCH must be a percentage"
            ) from error
        if not 1 <= percentage <= 100:
            raise ValueError(
                "OPENSEARCH_HYBRID_BM25_MINIMUM_SHOULD_MATCH must be between 1% and 100%"
            )

    def catalog_alias_for(self, analysis_group: str) -> str:
        """Select the catalog that belongs to the requested analysis group."""

        canonical_group = self.canonical_analysis_group(analysis_group)
        if canonical_group == "Asylee":
            return self.asylee_catalog_alias
        return self.refugee_catalog_alias

    @staticmethod
    def canonical_analysis_group(analysis_group: str) -> str:
        """Return the exact analysis-group value stored in occurrences."""

        normalized_group = analysis_group.strip().lower()
        if normalized_group == "asylee":
            return "Asylee"
        if normalized_group == "refugee":
            return "Refugee"
        raise ValueError("analysisGroup must be Asylee or Refugee")


config = Config.from_environment()
