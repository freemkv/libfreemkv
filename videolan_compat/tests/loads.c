/* Loads a library as a program does while it runs, and looks up functions: loads LIBRARY NAME... */
#include <stdio.h>

#ifdef _WIN32
#include <windows.h>
#define LOAD(path) LoadLibraryA(path)
#define FIND(library, name) GetProcAddress(library, name)
#else
#include <dlfcn.h>
#define LOAD(path) dlopen(path, RTLD_NOW)
#define FIND(library, name) dlsym(library, name)
#endif

int main(int argc, char **argv)
{
    if (argc < 3)
        return 2;
    void *library = (void *)LOAD(argv[1]);
    if (!library) {
        fprintf(stderr, "%s does not load\n", argv[1]);
        return 1;
    }
    for (int i = 2; i < argc; i++) {
        if (!FIND(library, argv[i])) {
            fprintf(stderr, "%s has no %s\n", argv[1], argv[i]);
            return 1;
        }
    }
    printf("%s: %d functions\n", argv[1], argc - 2);
    return 0;
}
