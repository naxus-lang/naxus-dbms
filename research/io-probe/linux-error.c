#include <stdlib.h>
void naxus_report_error(int code) { _Exit(code ? code : 1); }
