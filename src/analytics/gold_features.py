"""UTC country-hour feature grid. Input metrics are additive Spark partial aggregates."""
import numpy as np
import pandas as pd

def grid(metrics,coverage,clock,max_event):
    start=min(min(coverage).floor('h'),metrics.hour_utc.min())
    end=max(max(coverage).floor('h'),metrics.hour_utc.max())
    hours=pd.date_range(start,end,freq='h',name='hour_utc')
    codes=sorted(set(metrics.country)-{'Unknown'})+['Unknown']
    idx=pd.MultiIndex.from_product([hours,codes],names=['hour_utc','country'])
    df=metrics.groupby(['hour_utc','country']).sum().reindex(idx)
    slots=np.array([sum(coverage.get(h+pd.Timedelta(minutes=n),False) for n in (0,15,30,45)) for h in hours])
    complete=(slots==4)&(hours+pd.Timedelta(hours=1)<=clock)
    final=complete&(hours+pd.Timedelta(hours=3)<=min(clock,max_event))
    labels=np.select([final,complete,hours+pd.Timedelta(hours=1)>clock],
                     ['final','provisional','provisional'],default='gap')
    width=len(codes)
    for col in df:
        if col!='tone_sum': df[col]=df[col].fillna(0).astype('int64')
    df['observed_events']=df.event_count
    df['received_intervals']=np.repeat(slots,width)
    df['complete_hour']=np.repeat(complete,width)
    df['hour_status']=np.repeat(labels,width)
    df['global_events']=df.groupby(level=0).observed_events.transform('sum')
    df['global_share']=df.observed_events/df.global_events.replace(0,np.nan)
    for out,numerator,count in [('avg_tone','tone_sum','events_with_tone'),
                                ('article_mean','articles_sum','events_with_articles'),
                                ('source_mean','sources_sum','events_with_sources')]:
        df[out]=df[numerator]/df[count].replace(0,np.nan)
    valid=(df.observed_events-df.unknown_quad_events).replace(0,np.nan)
    df['conflict_share']=(df.quad3_events+df.quad4_events)/valid
    for i in range(1,5): df[f'quad{i}_share']=df[f'quad{i}_events']/valid
    # Keep partial activity for display. It cannot enter features, lags or baselines.
    df['event_count']=df.observed_events.where(df.complete_hour)
    for col in ['global_share','avg_tone','article_mean','source_mean','conflict_share']:
        df[col]=df[col].where(df.complete_hour)
    counts=pd.DataFrame(df.event_count.to_numpy().reshape(len(hours),width),index=hours)
    logged=np.log1p(counts)
    df['log_event_count']=logged.to_numpy().ravel()
    for lag in [1,24]: df[f'lag_{lag}h']=counts.shift(lag).to_numpy().ravel()
    # Previous 28 observations at matching UTC hour, with at least 14 valid days.
    for frame,prefix in [(counts,''),(logged,'log_')]:
        med=np.full(frame.shape,np.nan)
        mad=med.copy()
        for h in range(24):
            x=frame.iloc[h::24].to_numpy()
            if len(x)<=14: continue
            for i in range(14,len(x)):
                past=x[max(0,i-28):i]
                if np.isfinite(past[:,0]).sum()<14: continue
                m=np.nanmedian(past,axis=0)
                med[h+24*i]=m
                mad[h+24*i]=np.nanmedian(np.abs(past-m),axis=0)
        df[prefix+'rolling_median']=med.ravel()
        df[prefix+'rolling_mad']=mad.ravel()
    df['prior_14d_coverage']=np.repeat(pd.Series(complete).shift(1).rolling(336,min_periods=336).mean().to_numpy(),width)
    df=df.reset_index()
    df['action_country_code']=df.country.mask(df.country.eq('Unknown'))
    first=df.hour_utc.where(df.observed_events.gt(0)).groupby(df.country).transform('min')
    df['country_history_days']=(df.hour_utc-first).dt.days.clip(lower=0)
    df['eligible_for_scoring']=df.hour_status.eq('final') & df.country.ne('Unknown') & df.prior_14d_coverage.ge(.8) & df.rolling_median.notna() & df.country_history_days.ge(14)
    for col,values,k in [('hour',df.hour_utc.dt.hour,24),('weekday',df.hour_utc.dt.weekday,7)]:
        df[col]=values
        df[col+'_sin']=np.sin(2*np.pi*values/k)
        df[col+'_cos']=np.cos(2*np.pi*values/k)
    return df
