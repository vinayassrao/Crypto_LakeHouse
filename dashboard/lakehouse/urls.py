from django.urls import path

from . import views

app_name = "lakehouse"

urlpatterns = [
    path("", views.overview_view, name="overview"),
    path("live/", views.live_view, name="live"),
    path("analytics/", views.analytics_view, name="analytics"),
    path("pipeline/", views.pipeline_view, name="pipeline"),
    path("api/health/", views.health_api, name="health_api"),
    path("api/pairs/", views.pairs_api, name="pairs_api"),
    path("api/currencies/", views.currencies_api, name="currencies_api"),
    path("api/overview/", views.overview_api, name="overview_api"),
    path("api/ohlc/", views.ohlc_api, name="ohlc_api"),
    path("api/candles/", views.candles_api, name="candles_api"),
    path("api/performance/", views.performance_api, name="performance_api"),
    path("api/reconciliation/", views.reconciliation_api, name="reconciliation_api"),
    path("api/daily-volume/", views.daily_volume_api, name="daily_volume_api"),
    path("api/live/", views.live_api, name="live_api"),
    path("metrics/", views.metrics_view, name="metrics"),
]
