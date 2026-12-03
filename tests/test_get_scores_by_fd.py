from app.accessor import get_efficiency_by_forecast_date


def test_get_efficiency_by_fd():
    df = get_efficiency_by_forecast_date(
        "AR_INA_8_INA_24_Q",
        "5862",
        "Q.obs",
        "Q.sim",
        min_count=160,
        sim_tail=180,
        forecast_head=0
    )
    assert df is not None
    df.to_csv("data/scores/by_forecast_date/AR_INA_8.csv")
