from app.metrics import contingency, evaluate


def test_perfect():

    obs = [0,1.1,2.1,0,1.1,2.1,1.1,0,1.1,2.1]
    sim = [0,1.1,2.1,0,1.1,2.1,1.1,0,1.1,2.1]
    A, B, C, D = contingency(
        obs,
        sim,
        1,
        tol=0
    )
    assert A == 7
    assert B == 0
    assert C == 0
    assert D == 3

    res = evaluate(
        obs,
        sim,
        thresholds={
            "a": 1,
            "b": 2
        }, 
        tol=0
    )

    assert "a_POD" in res
    assert res["a_POD"] == A / (A + C)
    assert "a_FAR" in res
    assert res["a_FAR"] == B / (A + B)

def test_not_detect():

    obs = [0,1.1,2.1,0,1.1,2.1,1.1,0,1.1,2.1]
    sim = [0,0.9,2.1,0,1.1,2.1,1.1,0,0.9,2.1]

    A, B, C, D = contingency(
        obs,
        sim,
        1,
        tol=0
    )
    assert A == 5
    assert B == 0
    assert C == 2
    assert D == 3

    res = evaluate(
        obs,
        sim,
        thresholds={
            "a": 1,
            "b": 2
        }, 
        tol=0
    )
    
    assert "a_POD" in res
    assert res["a_POD"] == A / (A + C)
    assert "a_FAR" in res
    assert res["a_FAR"] == B / (A + B)

def test_false_alarm():

    obs = [0,1.1,2.1,0,1.1,2.1,1.1,0,1.1,2.1]
    sim = [1.1,1.1,2.1,0,1.1,2.1,1.1,1.1,1.1,2.1]

    A, B, C, D = contingency(
        obs,
        sim,
        1,
        tol=0
    )
    assert A == 7
    assert B == 2
    assert C == 0
    assert D == 1

    res = evaluate(
        obs,
        sim,
        thresholds={
            "a": 1,
            "b": 2
        }, 
        tol=0
    )
    
    assert "a_POD" in res
    assert res["a_POD"] == A / (A + C)
    assert "a_FAR" in res
    assert res["a_FAR"] == B / (A + B)

def test_tolerance():
    A, B, C, D = contingency(
        [0,1.1,2.1,0,  1.1,2.1,1.1,0,1.1,2.1],
        [0,0  ,0  ,2.1,0  ,2.1,0  ,0,2.1,0],
        2,
        tol=1
    )
    assert A == 3
    assert B == 0
    assert C == 0
    assert D == 5

def test_no_tolerance():
    A, B, C, D = contingency(
        [0,1.1,2.1,0,  1.1,2.1,1.1,0,1.1,2.1],
        [0,0  ,0  ,2.1,0  ,2.1,0  ,0,2.1,0],
        2,
        tol=0
    )
    assert A == 1
    assert B == 2
    assert C == 2
    assert D == 5

