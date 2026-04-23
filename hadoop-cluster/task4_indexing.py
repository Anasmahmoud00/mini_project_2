from pyspark import SparkContext

def run_task():
    sc = SparkContext("local", "Word Indexing Task")
    
    # 1. Load data (using a sample text)
    data = [
        "Sherlock Holmes was a great detective",
        "He liked solving mysteries",
        "Spark is powerful for big data",
        "Learning RDD transformations is essential"
    ]
    rdd = sc.parallelize(data)
    
    # Task 4 steps:
    # 1. Extract all words using flatMap()
    words = rdd.flatMap(lambda line: line.split(" "))
    
    # 2. Apply a filter() to remove any empty strings
    filtered_words = words.filter(lambda word: word != "")
    
    # 3. Use map() to create key-value pairs (first_letter_lowercase, word)
    indexed_words = filtered_words.map(lambda word: (word[0].lower(), word))
    
    # 4. Apply groupByKey() transformation
    grouped_data = indexed_words.groupByKey()
    
    # 5. Trigger take(3) action and print
    results = grouped_data.take(3)
    
    print("\n" + "="*40)
    print("  TASK 4 RESULTS (Take 3 Groups)")
    print("="*40)
    for key, values in results:
        print("'{0}': {1}".format(key, list(values)))
    print("="*40 + "\n")

if __name__ == "__main__":
    run_task()
