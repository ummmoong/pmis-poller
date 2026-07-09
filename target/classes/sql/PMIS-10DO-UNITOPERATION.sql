SELECT DATEADD(DAY,1,t1.[DAY]) as [DAY]
	,t1.NLDauDOTT_SX as S1NLDauDOTT_SX,0 as Status5, t2.NLDauDOTT_SX as S2NLDauDOTT_SX, 0 as Status6
	,t1.NLDauDOTT_KD as S1NLDauDOTT_KD,0 as Status7, t2.NLDauDOTT_KD as S2NLDauDOTT_KD, 0 as Status8
from BSX_VH_UNIT_DAY as t1
left join BSX_VH_UNIT_DAY as t2
on t1.[DAY] = t2.[DAY] and t2.UNITID = 'P03013.T02'
where t1.UNITID = 'P03013.T01' and t1.[DAY] > DATEADD(DAY,-100,GETDATE())
order by t1.[DAY] ASC;