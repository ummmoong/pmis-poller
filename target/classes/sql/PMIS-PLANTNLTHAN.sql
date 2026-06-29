SELECT TOP (10) DATEADD(DAY,1,[DAY]) as [DAY]
      ,[NHIETTRI]
	  ,0 as STATUS1
      ,[NLThanTTTC_SX]
	  ,0 as STATUS2
      ,[NLThanTonTC_T]
	  ,0 as STATUS3
      ,[NLThanNhap]
	  ,0 as STATUS4
  FROM [QLKT_SXD].[dbo].[BSX_VH_PLANT_NL_THAN]
    order by [DAY] desc;