uint64_t sql_tables(void) {
    unsigned char lo=0x11,hi=0x12;
    column("table_id","INTEGER");
    column("table_name","TEXT");
    if (range(&lo,1,&hi,1)) return INTERNAL;
    Word count=0;
    for (;;) {
        int found=next_pair();
        if (!found) return count==last_id ? 0 : INTERNAL;
        if (found<0 || key_size<2 || key_size>64 || key[0]!=lo || value_size!=4) return INTERNAL;
        Word id=number(value,4);
        if (!id || id>last_id) return INTERNAL;
        Json *r=json_object_new_array();
        add(r,json_object_new_int64(id));
        add(r,json_object_new_string_len((char *)key+1,(int)key_size-1));
        int err=append_row(r);
        if (err) return err;
        ++count;
    }
}
void sql_describe(void) {
    column("table_id","INTEGER");
    column("column_id","INTEGER");
    column("name","TEXT");
    column("type","TEXT");
    column("nullable","BOOLEAN");
    column("primary_key","BOOLEAN");
    for (unsigned i=0;i<field_count;++i) {
        Json *r=json_object_new_array();
        add(r,json_object_new_int64(table_id));
        add(r,json_object_new_int(i+1));
        add(r,str(names[fields[i].name]));
        add(r,str("INTEGER"));
        add(r,json_object_new_boolean(!fields[i].flags));
        add(r,json_object_new_boolean(fields[i].flags==2));
        add(rows,r);
    }
}
