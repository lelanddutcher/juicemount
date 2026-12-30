// Asks the kernel of a real Mac which programs are its own (jm_apple of look_darwin.h).
#include <stdio.h>
#include <unistd.h>
#include "look_darwin.h"

int main(void) {
	printf("launchd %d self %d none %d\n", jm_apple(1), jm_apple(getpid()), jm_apple(0x7ffffff0));
	return 0;
}
