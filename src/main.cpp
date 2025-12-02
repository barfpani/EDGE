#include "core.h"
#include <iostream>

int main() {
    std::cout << "[Main] EDGE Server starting...\n";

    Core core;
    if (!core.init()) {
        std::cerr << "[Main] Initialization failed!\n";
        return 1;
    }

    core.run();
    core.shutdown();

    std::cout << "[Main] Exiting cleanly.\n";
    return 0;
}
