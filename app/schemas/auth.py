from typing import Any

from pydantic import BaseModel, Field


class Token(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in: int
    scope: str = ""
    refresh_token: str | None = None


class Principal(BaseModel):
    sub: str
    username: str
    scopes: set[str] = Field(default_factory=set)
    namespaces: list[str] = Field(default_factory=list)
    is_service_account: bool = False
    issuer: str = ""
    claims: dict[str, Any] = Field(default_factory=dict, exclude=True)

    def has(self, *needed: str) -> bool:
        return "obs.admin" in self.scopes or all(s in self.scopes for s in needed)
