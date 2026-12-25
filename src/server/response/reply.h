void db_reply(U ok) {
    if (channel<0) return;
    if (!ok || (!logging_started && interrupted())) {
        reject_pending();
    } else {
        unsigned char h[21]={0};
        pack(h,4,17+result_size);
        pack(h+5,8,token);
        pack(h+13,8,seq);
        boundary("reply-before");
        if (db_transfer(channel,h,5,1)) {
            boundary("reply-part");
            if (db_transfer(channel,h+5,16,1)) db_transfer(channel,result_rows,result_size,1);
        }
    }
    close(channel);
    channel=-1;
}
