import re

from pydantic import BaseModel, ConfigDict, Field, field_validator

# Pre-compiled regex avoids heavy email-validator IDNA/DNS overhead on hot POST paths
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class UserCreate(BaseModel):

    name: str = Field(min_length=1, max_length=100)

    email: str = Field(min_length=3, max_length=150)

    @field_validator("email")
    @classmethod
    def validate_email_fast(cls, value: str) -> str:
        cleaned = value.strip().lower()
        if not _EMAIL_RE.match(cleaned):
            raise ValueError("Invalid email format")
        return cleaned


class UserResponse(BaseModel):

    id: int

    name: str

    email: str

    model_config = ConfigDict(from_attributes=True)


class UserQueuedResponse(BaseModel):

    status: str

    message: str

    email: str


class UserBulkCreate(BaseModel):

    users: list[UserCreate] = Field(min_length=1, max_length=1000)


class UserBulkQueuedResponse(BaseModel):

    status: str

    queued_count: int
