#!/usr/bin/env python3
import sys

def reducer():
    current_key = None
    words_list = []
    count = 0

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
            
        key, word = line.split("\t", 1)
        
        if current_key == key:
            words_list.append(word)
        else:
            if current_key and count < 3: # Only output first 3 groups (like take(3))
                print("'{0}': {1}".format(current_key, words_list))
                count += 1
            
            current_key = key
            words_list = [word]
            
    # Output last key if we haven't reached 3 groups
    if current_key and count < 3:
        print("'{0}': {1}".format(current_key, words_list))

if __name__ == "__main__":
    reducer()
