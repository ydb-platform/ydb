SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE
                    (case when level > 0
	                    then level
	                    else null
	                end) > 0;
