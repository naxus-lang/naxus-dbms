#pragma once
#include <stddef.h>

// Even the largest 15 tuples plus the COPY envelope fit the KV's 1 MiB bound.
enum { PAGE_ROWS=15 };
typedef unsigned long long TreeWord;
enum { SQL_MEMORY, SQL_TEMPORARY, SQL_PERSISTENT };
int esql_tree_new(unsigned mode,int data,int fresh,const unsigned char *initial,size_t bytes);
int esql_tree_close(void);
void esql_tree_version(TreeWord *token, TreeWord *seq);
int esql_tree_page(const unsigned char *query, size_t bytes,
                   unsigned char **page, size_t *end);
int esql_is_preview(void);
int esql_tree_apply(TreeWord token, TreeWord seq, unsigned char *group,
                    size_t bytes, unsigned operations);
