from src.data import generate, split_data

def test_generation_and_split_reproducible(spark):
    a = generate(spark,1000,1)
    b = generate(spark,1000,5)
    cols = ['id','x1','x2','x3','x4','x5','label','split']
    assert a.select(*cols).exceptAll(b.select(*cols)).count() == 0
    assert b.select(*cols).exceptAll(a.select(*cols)).count() == 0
    assert a.where('label NOT IN (0.0,1.0)').count() == 0
    assert a.select('id').distinct().count() == 1000

def test_split_no_overlap(spark):
    parts = split_data(generate(spark,1000,3))
    assert sum(frame.count() for frame in parts.values()) == 1000
    assert all(frame.count() > 0 for frame in parts.values())
    for a,b in [('train','validation'),('train','test'),('validation','test')]:
        assert parts[a].select('id').intersect(parts[b].select('id')).count() == 0
