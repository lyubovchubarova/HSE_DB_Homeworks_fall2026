from src.train_als import initial_grid, choose_best


def test_grid_and_choice():
    grid=initial_grid({'rank':[32,64,128], 'regParam':[.05,.1]})
    assert len(grid)==6
    assert {r['rank'] for r in grid}=={32,64,128}
    assert all(r['maxIter']==10 for r in grid)
    rows=[dict(precision_at_10=.1,full_list_coverage=.9,fit_seconds=2),
          dict(precision_at_10=.2,full_list_coverage=.9,fit_seconds=3),
          dict(precision_at_10=.2,full_list_coverage=1.,fit_seconds=4)]
    assert choose_best(rows)==rows[2]
