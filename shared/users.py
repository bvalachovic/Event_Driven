"""The entire user directory. No auth, no database -- two hardcoded people.

Person 1 assigns tasks (App A). Person 2 receives them (App B).
"""

USERS: dict[str, str] = {
    "person1": "Person 1",
    "person2": "Person 2",
}


def is_known_user(user_id: str) -> bool:
    return user_id in USERS


def display_name(user_id: str) -> str:
    """Fall back to the raw id so an unknown user shows up visibly rather than
    crashing a template."""
    return USERS.get(user_id, user_id)
