# The basis

A MongoDB database is used in order to communicate all the machines and for
persistence purposes, allowing fault tolerancy. In the basic, the tool needs
to know:

- A **connection string** which indicates the destination of all MongoDB queries.

- A **database name** (denoted as `dbname`) which indicates the name of the collection
  available for the Map-Reduce task. **Reusing** this collection is dangerous because
  Lua-MapReduce could delete your data.

- A **Map-Reduce task** given in the form of multiple Lua modules. It is possible to write
  all the task in one Lua script, but you need to provide the same Lua module for every
  Map-Reduce function.

- Optionally the **authentication credentials** (denoted as `auth`)
  if you need to authorize the connection for
  the given `dbname`.

The connection string, `dbname` and `auth` are needed by both programs, the server and
the workers. The purpose of them is:

- The **server** creates the `dbname` if needed and creates all the needed collections.
  The most important collections are:

  - `dbname.task` stores information about the current task and its status. At the end
  of the execution statistics about time needed for Map and Reduce jobs will be written
  in this collection.

  - `dbname.map_jobs` stores as many elements as Map jobs you have defined in your **task**
        function. The jobs are
        taken by the workers as soon as possible, and in a random fashion. It is not possible
        (currently) to define how jobs will be distributed. Mappers take one job and execute
        your **map** function.
  - `dbname.red_jobs` is the equivalent but with the Reduce jobs defined by your task.
        This size depends on the keys returned by Mappers and how this keys are groupped by
        your **partition** function. Reducers take one job and execute your **reduce** function.
  - `dbname.fs.files` and `dbname.fs.chunks` are the GridFS collections. The result of
        your task will be stored there with filenames named `result.P???` where ??? is the
        number of the partition. So, will be as many GridFS files as partitions, and all
        the keys corresponding to one partition will be stored together. This data would be
        removed before the end of the execution depending on the result value of your
        **final** function.

- The **workers**, which read from the `dbname.map_jobs` or `dbname.red_jobs` and execute
  the first available job. Mappers input depends in your task scripts,
  they use the (key,value)
  pairs returned by the **task** function, and produce several (key',value') pairs. These
  result pairs will be stored in in an intermediate storage sorted by keys.
  This storage could be the GridFS
  collection (which could be sharded if you do that using MongoShell), a shared file system
  path or a local file system path with scp+public_keys for synchronization. Mappers result
  will be partitioned following your partition function. Reducers will take Mappers result.
  At most, a reducer could read its input from as many intermediate files as Map jobs are
  defined in your task. All this input files will be merged in order to combine together
  all the values available for one key. Reducers result is directly stored at the GridFS
  collection in the definitive result files.
