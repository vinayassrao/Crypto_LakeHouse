from django.apps import AppConfig


class LakehouseConfig(AppConfig):
    """Django application configuration for the lakehouse app."""

    default_auto_field = "django.db.models.BigAutoField"
    name = "lakehouse"
