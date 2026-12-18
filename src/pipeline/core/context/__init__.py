"""Context des étapes et environnements d'exécution (`--env`)."""

from pipeline.core.context.context import Context
from pipeline.core.context.executionContext import ExecutionContext
from pipeline.core.context.githubExecutionContext import GithubExecutionContext
from pipeline.core.context.localExecutionContext import LocalExecutionContext

EXECUTION_CONTEXTS: dict[str, type[ExecutionContext]] = {
    "local": LocalExecutionContext,
    "github": GithubExecutionContext,
}

__all__ = ["EXECUTION_CONTEXTS", "Context", "ExecutionContext", "GithubExecutionContext", "LocalExecutionContext"]
