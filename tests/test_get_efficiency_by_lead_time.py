from app.accessor import get_efficiency_by_lead_time


def test_get_efficiency(tmp_path):
    df = get_efficiency_by_lead_time(
        "AR_INA_8_INA_24_Q",
        "5862",
        "Q.obs",
        "Q.sim"
    )
    assert df is not None
    df.to_csv(tmp_path / "AR_INA_8.csv")
