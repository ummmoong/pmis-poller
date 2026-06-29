SELECT DATEADD(DAY,1,p.[DAY]) as [DAY], [NLDauDOTon_T]
FROM [QLKT_SXD].[dbo].[BSX_VH_PLANT_DAY] as p
Left join [QLKT_SXD].[dbo].[BSX_VH_PLANT_NL_THAN] as c on p.PLANTID = c.PLANTID and p.[DAY] = c.[DAY]
where p.PLANTID = 'P03013' and p.[DAY] > DATEADD(DAY, -3, GETDATE()) and p.[DAY] < DATEADD(DAY,-1,GETDATE())
and c.PLANTID = 'P03013' and c.[DAY] > DATEADD(DAY, -3, GETDATE()) and c.[DAY] < DATEADD(DAY,-1,GETDATE())
order by [DAY];