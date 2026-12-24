from pathlib import Path
import sys
import pandas as pd
import numpy as np
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src/analytics'))
from gold_features import grid

def test_grid():
    hours=pd.date_range('2026-01-01',periods=400,freq='h')
    end=hours[-1]+pd.Timedelta(hours=1)
    coverage={t:True for t in pd.date_range(hours[0],periods=1600,freq='15min')}
    m=pd.DataFrame(dict(hour_utc=hours,country='PK',event_count=np.arange(1,401),
        tone_sum=10,events_with_tone=2,articles_sum=12,events_with_articles=3,
        sources_sum=14,events_with_sources=2,unknown_quad_events=0,
        quad1_events=np.arange(400),quad2_events=0,quad3_events=1,quad4_events=0))
    def build():
        df=grid(m,coverage,end,hours[-1])
        assert not df.loc[df.country.eq('Unknown'),'eligible_for_scoring'].any()
        return df[df.country.eq('PK')].reset_index(drop=True)
    before=build()
    assert before.eligible_for_scoring.iloc[336] and not before.eligible_for_scoring.iloc[335]
    assert before.rolling_median[336]==np.median(np.arange(1,337,24))
    assert before.lag_1h[336]==336 and before.lag_24h[336]==313
    assert before.avg_tone[1]==5 and before.conflict_share[1]==.5 and before.article_mean[1]==4
    assert not before.eligible_for_scoring.iloc[-1]
    coverage[hours[345]]=False
    gap=build()
    assert gap.hour_status[345]=='gap' and np.isnan(gap.event_count[345]) and np.isnan(gap.lag_1h[346])
    assert np.isnan(gap.lag_24h[369])
    coverage[hours[345]]=True
    m.loc[345,'event_count']+=10
    repaired=build()
    pd.testing.assert_frame_equal(before.iloc[:345],repaired.iloc[:345])
    assert repaired.lag_1h[346]==356 and repaired.lag_24h[369]==356
    assert before.rolling_median[345]==repaired.rolling_median[345]
    print('PASS gap, recovery, causality, lags, ratios, baseline, eligibility')

if __name__=='__main__': test_grid()
