package com.sigmob.realtime.bean;

import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Date;

/**
 * @author: guanchen.yang
 * @date: 2022-08-17 19:20
 **/
@Data
@NoArgsConstructor
public class DwdMetaData {
    public String originalColumn;
    public String numberPoint;
    public String dimensionField;
    public String dwdColumn;
    public String widenCode;
    public String extendCode;
    public String demandPerson;
    public Date addDate;
    public Date updateDate;
    public String updateContent;
    public boolean isUpdate;
    public String columnMeaning;
    public String dataType;


    public DwdMetaData(String originalColumn, String numberPoint, String dimensionField, String dwdColumn,
                       String widenCode, String extendCode, String demandPerson, Date addDate, Date updateDate, String updateContent,
                       boolean isUpdate, String columnMeaning, String dataType) {
        this.originalColumn = originalColumn;
        this.numberPoint = numberPoint;
        this.dimensionField = dimensionField;
        this.dwdColumn = dwdColumn;
        this.widenCode = widenCode;
        this.extendCode = extendCode;
        this.demandPerson = demandPerson;
        this.addDate = addDate;
        this.updateDate = updateDate;
        this.updateContent = updateContent;
        this.isUpdate = isUpdate;
        this.columnMeaning = columnMeaning;
        this.dataType = dataType;
    }
}
